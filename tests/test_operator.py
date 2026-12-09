"""R2 (P0-r3.1 §5): operator CLI (export-metadata, delete), token handling, https refusal, container, operating.md.

Required by the slice: CLI tests; a token is printed once and never appears in argv; the export has no body column.
"""
import io
import json
import os
import re
import shutil
import stat
import tempfile
import unittest
from datetime import datetime, timezone
from unittest import mock

from relay import cli
from relay.storage.sqlite import SqliteStorage, SqliteTenant

from tests.helpers import A1, A2

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SECRET_BODY = "body-canary-7f3e1c the quick brown fox"
NOW = datetime(2026, 12, 3, 21, 0, 0, tzinfo=timezone.utc)


def run(data, *argv, stdin=""):
    out = io.StringIO()
    cli.main(["--data", data] + list(argv), out=out, stdin=io.StringIO(stdin))
    return out.getvalue()


def envelope(n, sender=A1, recipient=A2, kind="message", **extra):
    env = {"v": 1, "id": "message-%032x" % n, "from": sender, "to": recipient, "kind": kind,
           "sent_at": "2026-12-03T21:00:00Z", "body": SECRET_BODY + " %d" % n}
    env.update(extra)
    return json.dumps(env)


def subcommands(p, prefix=()):
    """(path, parser) for every leaf command of the CLI."""
    import argparse
    found = []
    for action in p._actions:
        if isinstance(action, argparse._SubParsersAction):
            for name, sub in action.choices.items():
                found.extend(subcommands(sub, prefix + (name,)))
    if not found and prefix:
        found.append((prefix, p))
    return found


class OperatorCliTest(unittest.TestCase):
    def setUp(self):
        self.data = tempfile.mkdtemp(prefix="relay-op-")
        self.addCleanup(shutil.rmtree, self.data, True)
        self.tenant = run(self.data, "tenant", "add", "Alpha").strip()
        run(self.data, "route", "add", self.tenant, A1, A2, "--both")

    def _mail(self):
        """Three envelopes: one stored, one acked (body deleted), one question still open."""
        store = SqliteTenant(self.data, self.tenant)
        try:
            res = store.send([envelope(1), envelope(2),
                              envelope(3, kind="question", question_id="question-%032x" % 9)], A1, NOW)
            self.assertEqual([r["result"] for r in res["results"]], ["accepted"] * 3)
            store.ack([{"id": "message-%032x" % 2, "result": "accepted", "event_id": "event-abc"}], A2, NOW)
        finally:
            store.close()

    # ---- export-metadata ------------------------------------------------------------------------
    def test_export_metadata_lists_envelopes_without_bodies(self):
        self._mail()
        target = os.path.join(self.data, "export.ndjson")
        old_umask = os.umask(0)  # the open() mode, not the caller's umask, makes the export 0o600
        try:
            out = run(self.data, "tenant", "export-metadata", self.tenant, target)
        finally:
            os.umask(old_umask)
        self.assertIn("3 envelopes", out)
        raw = open(target, "rb").read()
        self.assertNotIn(b"body-canary", raw)
        rows = [json.loads(line) for line in raw.decode("utf-8").splitlines()]
        envs = [r for r in rows if r["type"] == "envelope"]
        self.assertEqual(sorted(r["id"] for r in envs), ["message-%032x" % n for n in (1, 2, 3)])
        for r in rows:
            self.assertNotIn("body", r)
            self.assertNotIn("meta", r)
        states = {r["id"]: r["state"] for r in envs}
        self.assertEqual(states["message-%032x" % 2], "delivered")       # export shows the database's names (d3)
        self.assertEqual(states["message-%032x" % 1], "stored")
        self.assertIn({"type": "route", "sender": A1, "recipient": A2},
                      [{k: r[k] for k in ("type", "sender", "recipient")} for r in rows if r["type"] == "route"])
        self.assertEqual(stat.S_IMODE(os.stat(target).st_mode), 0o600)

    def test_export_includes_question_rows(self):
        """Vesper L2 (PR #3): the open question is exported as a question row, without its free fields."""
        self._mail()
        target = os.path.join(self.data, "export.ndjson")
        out = run(self.data, "tenant", "export-metadata", self.tenant, target)
        self.assertIn("1 questions", out)
        rows = [json.loads(line) for line in open(target, encoding="utf-8").read().splitlines()]
        questions = [r for r in rows if r["type"] == "question"]
        self.assertEqual(len(questions), 1, rows)
        self.assertIn("question-%032x" % 9, json.dumps(questions[0]))
        self.assertNotIn("body-canary", json.dumps(questions[0]))

    def test_export_failure_leaves_no_partial_file(self):
        """Vesper n3 (PR #3): an export that fails partway removes the file it created."""
        self._mail()
        target = os.path.join(self.data, "export.ndjson")

        def broken(store_self):
            yield {"type": "route", "sender": A1, "recipient": A2, "created_at": "x"}
            raise RuntimeError("disk gone")
        with mock.patch.object(SqliteTenant, "export_metadata", broken):
            with self.assertRaises(RuntimeError):
                run(self.data, "tenant", "export-metadata", self.tenant, target)
        self.assertFalse(os.path.exists(target))

    def test_export_existing_file_is_kept_on_refusal(self):
        """The cleanup for n3 removes only a file this export created, never one that was already there."""
        target = os.path.join(self.data, "export.ndjson")
        with open(target, "w") as fh:
            fh.write("keep")
        with self.assertRaises(SystemExit):
            run(self.data, "tenant", "export-metadata", self.tenant, target)
        self.assertEqual(open(target).read(), "keep")

    def test_export_has_no_body_column(self):
        """The export reads named columns only, and none of them carries text from the body or the free fields."""
        from relay import core
        cols = set(core.EXPORT_ENVELOPE_COLUMNS)
        self.assertFalse(cols & {"body", "meta", "answers"}, cols)
        self.assertIn("payload_sha256", cols)

    def test_export_refuses_existing_file(self):
        target = os.path.join(self.data, "export.ndjson")
        with open(target, "w") as fh:
            fh.write("keep\n")
        with self.assertRaises(SystemExit):
            run(self.data, "tenant", "export-metadata", self.tenant, target)
        self.assertEqual(open(target).read(), "keep\n")

    def test_export_unknown_tenant_writes_nothing(self):
        target = os.path.join(self.data, "export.ndjson")
        with self.assertRaises(SystemExit):
            run(self.data, "tenant", "export-metadata", "t_0000000000000000", target)
        self.assertFalse(os.path.exists(target))

    # ---- delete -------------------------------------------------------------------------------
    def test_delete_needs_matching_confirm(self):
        with self.assertRaises(SystemExit):
            run(self.data, "tenant", "delete", self.tenant, "--confirm", "t_0000000000000000")
        self.assertIn(self.tenant, run(self.data, "tenant", "list"))
        self.assertEqual(run(self.data, "route", "list", self.tenant).count(A1), 2)

    def test_delete_removes_rows_tokens_and_tenant(self):
        self._mail()
        token = run(self.data, "token", "issue", self.tenant, "relay", A1, "--host", "mini").strip()
        other = run(self.data, "tenant", "add", "Beta").strip()
        other_token = run(self.data, "token", "issue", other, "relay", A1, "--host", "mini").strip()
        run(self.data, "route", "add", other, A1, A2)
        out = run(self.data, "tenant", "delete", self.tenant, "--confirm", self.tenant)
        self.assertIn("deleted " + self.tenant, out)
        self.assertNotIn(self.tenant, run(self.data, "tenant", "list"))
        control = SqliteStorage(self.data)
        try:
            self.assertIsNone(control.lookup(token))
            self.assertIsNotNone(control.lookup(other_token))
            for table in ("tokens", "routes", "envelopes", "questions", "counters"):
                self.assertEqual(control.conn.execute("SELECT COUNT(*) FROM %s WHERE tenant_id = ?" % table,
                                                      (self.tenant,)).fetchone()[0], 0, table)
            self.assertEqual(control.routes(other), [(A1, A2)])
        finally:
            control.close()
        self.assertIn(other, run(self.data, "tenant", "list"))
        # Two bodies were never acked; the row deletes zero them in the file and the checkpoint empties the WAL.
        base = os.path.join(self.data, "relay.sqlite3")
        for path in (base, base + "-wal"):
            if os.path.exists(path):
                with open(path, "rb") as fh:
                    self.assertNotIn(SECRET_BODY.encode(), fh.read(), path)

    def test_delete_unknown_tenant_refused(self):
        with self.assertRaises(SystemExit):
            run(self.data, "tenant", "delete", "t_0000000000000000", "--confirm", "t_0000000000000000")

    # ---- tokens: printed once, never in argv ----------------------------------------------------
    def test_token_printed_once_and_stored_only_as_hash(self):
        out = run(self.data, "token", "issue", self.tenant, "relay", A1, "--host", "mini")
        token = out.strip()
        self.assertEqual(out, token + "\n")
        self.assertRegex(token, r"^rly_relay_[A-Za-z0-9_-]{43}$")
        self._mail()
        target = os.path.join(self.data, "export.ndjson")
        later = [run(self.data, "token", "list", self.tenant), run(self.data, "tenant", "list"),
                 run(self.data, "route", "list", self.tenant), run(self.data, "sweep"),
                 run(self.data, "tenant", "export-metadata", self.tenant, target), open(target).read()]
        for text in later:
            self.assertNotIn(token, text)
        for root, _dirs, files in os.walk(self.data):
            for name in files:
                with open(os.path.join(root, name), "rb") as fh:
                    self.assertNotIn(token.encode(), fh.read(), name)

    def test_no_command_takes_a_token_in_argv(self):
        """No leaf command has an argument that could carry a token; revoke takes none and reads stdin."""
        leaves = dict(subcommands(cli.parser()))
        self.assertIn(("token", "revoke"), leaves)
        self.assertIn(("tenant", "export-metadata"), leaves)
        self.assertIn(("tenant", "delete"), leaves)
        for path, p in leaves.items():
            for action in p._actions:
                names = [action.dest] + list(action.option_strings)
                for name in names:
                    self.assertNotRegex(name, r"(?i)token|secret|password", (path, name))
        revoke = leaves[("token", "revoke")]
        self.assertEqual([a.dest for a in revoke._actions if a.dest != "help"], [])

    def test_revoke_with_token_in_argv_is_refused_and_revokes_nothing(self):
        token = run(self.data, "token", "issue", self.tenant, "relay", A1, "--host", "mini").strip()
        with mock.patch("sys.stderr", io.StringIO()):
            with self.assertRaises(SystemExit):
                run(self.data, "token", "revoke", token)
        control = SqliteStorage(self.data)
        try:
            self.assertIsNotNone(control.lookup(token))
        finally:
            control.close()

    # ---- https refusal ------------------------------------------------------------------------
    def test_serve_refuses_without_https_before_opening_data(self):
        fresh = os.path.join(self.data, "fresh")
        for argv, env in ((["serve"], {}),
                          (["serve", "--public-url", "http://relay.example"], {}),
                          (["serve"], {"RELAY_PUBLIC_URL": "http://relay.example"}),
                          (["serve", "--public-url", "HTTPS-ish://relay.example"], {})):
            with mock.patch.dict(os.environ, env, clear=False):
                if not env:
                    os.environ.pop("RELAY_PUBLIC_URL", None)
                with self.assertRaises(SystemExit) as caught:
                    cli.main(["--data", fresh] + argv, out=io.StringIO(), stdin=io.StringIO())
                self.assertIn("https://", str(caught.exception))
            self.assertFalse(os.path.exists(fresh), argv)

    def test_serve_check_accepts_https_and_insecure_dev(self):
        self.assertIsNone(cli.serve_check("https://relay.example", False))
        self.assertIsNone(cli.serve_check(None, True))

    def test_serve_check_refuses_https_without_host(self):
        """Vesper n1 (PR #3): "https://" with an empty host is not a public URL."""
        for url in ("https://", "https:///path", "https://:443"):
            with self.assertRaises(SystemExit, msg=url):
                cli.serve_check(url, False)

    def test_serve_check_refuses_an_unparsable_url_with_the_message(self):
        """Vesper n4 (PR #4): urlsplit's ValueError must become the SystemExit message, not a traceback."""
        for url in ("https://[::1", "https://[::1/x"):
            with self.assertRaises(SystemExit, msg=url) as caught:
                cli.serve_check(url, False)
            self.assertIn("--public-url", str(caught.exception))

    def test_serve_takes_https_url_from_env_without_flag(self):
        """Vesper L1 (PR #3): the Dockerfile CMD passes no --public-url, so RELAY_PUBLIC_URL=https://... alone must
        get past the check (to make_app)."""
        fresh = os.path.join(self.data, "fresh")

        class Reached(Exception):
            pass

        def fake_make_app(data, **kw):
            raise Reached(data)
        with mock.patch.dict(os.environ, {"RELAY_PUBLIC_URL": "https://relay.example"}, clear=False), \
                mock.patch("relay.app.make_app", fake_make_app):
            with self.assertRaises(Reached) as caught:
                cli.main(["--data", fresh, "serve"], out=io.StringIO(), stdin=io.StringIO())
        self.assertEqual(str(caught.exception), fresh)


class ContainerAndDocsTest(unittest.TestCase):
    def read(self, *parts):
        with open(os.path.join(ROOT, *parts), encoding="utf-8") as fh:
            return fh.read()

    def test_container_runs_non_root_with_one_volume_and_pinned_dependency(self):
        df = self.read("Dockerfile")
        self.assertRegex(df, r"(?m)^USER 10001$")
        self.assertIn('VOLUME ["/data"]', df)
        self.assertIn('ENTRYPOINT ["python", "-m", "relay", "--data", "/data"]', df)
        self.assertRegex(df, r'(?m)^CMD \["serve", ')
        self.assertIn("--require-hashes", df)
        self.assertNotRegex(df, r"(?i)insecure-dev|RELAY_PUBLIC_URL=http:")
        req = self.read("requirements.txt")
        pins = [l for l in req.splitlines() if l and not l.startswith("#") and not l.startswith(" ")]
        self.assertEqual(len(pins), 1)
        self.assertRegex(pins[0], r"^waitress==\d+\.\d+\.\d+ \\$")
        self.assertRegex(req, r"--hash=sha256:[0-9a-f]{64}")

    def test_operating_md_lists_every_cli_command(self):
        """Doc and CLI can't drift: every leaf command is in docs/operating.md, and every command named there exists."""
        doc = self.read("docs", "operating.md")
        leaves = {" ".join(path) for path, _p in subcommands(cli.parser())}
        for name in leaves:
            self.assertIn("`%s" % name, doc, name)
        named = set(re.findall(r"^\| `([a-z][a-z-]*(?: [a-z][a-z-]*)?)", doc, re.M))
        self.assertTrue(named)
        self.assertEqual(sorted(named - leaves), [])


if __name__ == "__main__":
    unittest.main()
