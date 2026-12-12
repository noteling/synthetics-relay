"""Corp deploy CD4b part A: IT's batch commands (Codex GO 12-12, rulings b1-b3 and the two issue-batch conditions).

`token issue-batch T --employees FILE --out-dir D` (SQLite and Postgres) writes D/<person>/<employee-id>.token, 0600
in 0700 folders, the token's host label being the person; a bad FILE is refused whole before anything is issued; it
is all or none: a failure part way revokes every token it issued and removes D, and a revoke that fails is listed by
token id with the exact `token revoke-id` command (exit non-zero, D still removed, never a token in the text).
`grant-batch T --employees FILE [--company MODE] [--project NAME:MODE ...]` (Postgres, the engine at PROJECTS_PIN)
checks the company log and every project before any grant, is idempotent (unchanged / changed from read / kept write),
and stops at the first error naming the rows done; a rerun of the same command completes it. CD5c (Codex ruling B,
12-12) changed one CD4b behaviour on purpose: a batch no longer lowers write to read (it was `changed from write`);
test_grants_then_unchanged_then_changed now pins `kept write (asked read)`. More in tests/test_cd5c_grant_batch.py.
"""
import io
import os
import re
import shutil
import stat
import tempfile
import unittest

from relay import batch, cli
from tests.helpers import RelayCase
from tests import test_p3b_projects as p3b
from tests.test_p3b_projects import engine


def emp(n):
    return "employee-%032x" % n


E1, E2, E3, E4 = emp(1), emp(2), emp(3), emp(4)
ROWS = [("ann", E1), ("ann", E2), ("bob", E3), ("cy.d-e_f", E4)]


def write_csv(dirpath, rows, header="person,employee-id", name="people.csv"):
    path = os.path.join(dirpath, name)
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(header + "\n")
        for r in rows:
            fh.write(",".join(r) + "\n")
    return path


class Hook(object):
    """FAULT_HOOK raising at chosen (stage, index) points; restored at cleanup."""

    def __init__(self, case, fail):
        self.fail, self.calls = set(fail), []
        batch.FAULT_HOOK = self
        case.addCleanup(setattr, batch, "FAULT_HOOK", None)

    def __call__(self, stage, index):
        self.calls.append((stage, index))
        if (stage, index) in self.fail:
            raise OSError(28, "No space left on device (injected at %s %d)" % (stage, index))


class IssueBatchBase(object):
    """Shared by the SQLite and Postgres runs; self.run_cli(*argv) and self.control."""

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="cd4b-")
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.t = self.control.add_tenant("acme")
        self.csv = write_csv(self.tmp, ROWS)
        self.d = os.path.join(self.tmp, "out")
        old = os.umask(0)   # so a mode the code leaves wide shows; restored at cleanup
        self.addCleanup(os.umask, old)

    def issue(self, *extra, csv=None, d=None):
        return self.run_cli("token", "issue-batch", self.t, "--employees", csv or self.csv, "--out-dir",
                            d or self.d, *extra)

    def refused(self, *argv):
        with self.assertRaises(SystemExit) as cm:
            self.run_cli(*argv)
        return str(cm.exception)

    def live(self):
        return [t for t in self.control.tokens(self.t) if not t["revoked_at"]]

    def test_layout_modes_labels_and_next_step(self):
        out = self.issue()
        d = os.path.abspath(self.d)
        self.assertEqual(stat.S_IMODE(os.lstat(d).st_mode), 0o700)
        self.assertEqual(sorted(os.listdir(d)), ["ann", "bob", "cy.d-e_f"])
        for person, e in ROWS:
            folder = os.path.join(d, person)
            self.assertEqual(stat.S_IMODE(os.lstat(folder).st_mode), 0o700, folder)
            path = os.path.join(folder, e + ".token")
            st = os.lstat(path)
            self.assertTrue(stat.S_ISREG(st.st_mode))
            self.assertEqual(stat.S_IMODE(st.st_mode), 0o600, path)
            self.assertEqual(st.st_uid, os.getuid())
            with open(path, encoding="ascii") as fh:
                text = fh.read()
            self.assertTrue(text.endswith("\n") and text.count("\n") == 1, text)
            info = self.control.lookup(text.strip())
            self.assertIsNotNone(info, path)
            self.assertEqual((info["tenant_id"], info["label"], info["host"]), (self.t, e, person))
            self.assertIn("%s\t%s\t%s\n" % (person, e, path), out)
            self.assertNotIn(text.strip(), out)   # a token is never printed
        self.assertEqual(sorted(os.listdir(os.path.join(d, "ann"))), [E1 + ".token", E2 + ".token"])
        self.assertEqual(len(self.live()), 4)
        self.assertIn("issued 4 tokens for 3 people in %s\n" % d, out)
        self.assertIn("synthetics --home H company join --server URL --tenant %s --token-dir <their folder> "
                      "--all-homes --confirm" % self.t, out)

    def test_existing_out_dir_refused_nothing_issued(self):
        os.mkdir(self.d)
        msg = self.refused("token", "issue-batch", self.t, "--employees", self.csv, "--out-dir", self.d)
        self.assertIn("exists; give a new folder", msg)   # the explicit check, not mkdir's own EEXIST
        self.assertEqual(self.control.tokens(self.t), [])
        self.assertEqual(os.listdir(self.d), [])
        open(os.path.join(self.tmp, "afile"), "w").close()   # a file, and a dangling symlink, are refused too
        os.symlink(os.path.join(self.tmp, "nowhere"), os.path.join(self.tmp, "link"))
        for name in ("afile", "link"):
            msg = self.refused("token", "issue-batch", self.t, "--employees", self.csv, "--out-dir",
                               os.path.join(self.tmp, name))
            self.assertIn("exists; give a new folder", msg)
        self.assertEqual(self.control.tokens(self.t), [])

    def test_bad_rows_all_listed_before_anything(self):
        bad = write_csv(self.tmp, [("ann", E1), ("../x", E2), ("bob", "employee-123"), ("cy", E1), ("Ann", E3),
                                   ("dee", E4, "extra"), (".hidden", emp(5))], name="bad.csv")
        msg = self.refused("token", "issue-batch", self.t, "--employees", bad, "--out-dir", self.d)
        for line in (3, 4, 5, 6, 7, 8):
            self.assertIn("line %d:" % line, msg)
        self.assertNotIn("line 2:", msg)
        self.assertIn("has 6 bad rows", msg)
        self.assertIn("also on line 2", msg)
        self.assertIn("only in case", msg)
        self.assertIn("nothing was issued", msg)
        self.assertFalse(os.path.lexists(self.d))
        self.assertEqual(self.control.tokens(self.t), [])

    def test_header_and_empty_files_refused(self):
        cases = [(write_csv(self.tmp, [("ann", E1)], header="name,employee", name="h.csv"), "header"),
                 (write_csv(self.tmp, [], name="e.csv"), "no rows"),
                 (os.path.join(self.tmp, "missing.csv"), "not a readable CSV")]
        with open(os.path.join(self.tmp, "z.csv"), "w") as fh:
            fh.write("\n\n")
        cases.append((os.path.join(self.tmp, "z.csv"), "empty"))
        for path, text in cases:
            msg = self.refused("token", "issue-batch", self.t, "--employees", path, "--out-dir", self.d)
            self.assertIn(text, msg, path)
        self.assertFalse(os.path.lexists(self.d))
        self.assertEqual(self.control.tokens(self.t), [])

    def test_unknown_or_disabled_tenant(self):
        msg = self.refused("token", "issue-batch", "t_0000000000000000", "--employees", self.csv, "--out-dir",
                           self.d)
        self.assertIn("no such tenant", msg)
        self.control.disable_tenant(self.t)
        msg = self.refused("token", "issue-batch", self.t, "--employees", self.csv, "--out-dir", self.d)
        self.assertIn("disabled", msg)
        self.assertFalse(os.path.lexists(self.d))
        self.assertEqual(self.control.tokens(self.t), [])

    def test_failure_part_way_revokes_all_and_removes_d(self):
        hook = Hook(self, {("write", 2)})
        msg = self.refused("token", "issue-batch", self.t, "--employees", self.csv, "--out-dir", self.d)
        self.assertIn(("write", 2), hook.calls)
        self.assertIn("stopped at line 4 (bob, %s)" % E3, msg)
        self.assertIn("revoked 3 of 3 tokens this run issued", msg)
        self.assertIn("fix that (", msg)
        self.assertIn("then rerun the same command", msg)
        self.assertNotIn("STILL LIVE", msg)
        self.assertNotIn("rly_", msg)
        self.assertFalse(os.path.lexists(self.d))
        toks = self.control.tokens(self.t)
        self.assertEqual(len(toks), 3)
        self.assertEqual(self.live(), [])
        batch.FAULT_HOOK = None   # the rerun of the same command now succeeds
        self.issue()
        self.assertEqual(len(self.live()), 4)

    def test_failed_revoke_listed_with_command_and_d_removed(self):
        Hook(self, {("write", 3), ("revoke", 1)})
        msg = self.refused("token", "issue-batch", self.t, "--employees", self.csv, "--out-dir", self.d)
        self.assertFalse(os.path.lexists(self.d))
        self.assertNotIn("rly_", msg)
        live = self.live()
        self.assertEqual([(t["label"], t["host"]) for t in live], [(E2, "ann")])
        tid = live[0]["id"]
        self.assertIn("revoked 3 of 4 tokens this run issued", msg)
        self.assertIn("STILL LIVE", msg)
        m = re.search(r"%s: python -m relay (.*) token revoke-id %s %s\n?" % (re.escape(tid), self.t, re.escape(tid)),
                      msg)
        self.assertIsNotNone(m, msg)
        self.assertEqual(len(re.findall(r"token revoke-id", msg)), 1)
        self.assertEqual(m.group(1), self.where_text())
        batch.FAULT_HOOK = None
        self.assertEqual(self.run_cli("token", "revoke-id", self.t, tid), "%s\trevoked\n" % tid)
        self.assertEqual(self.live(), [])

    def test_revoke_that_returns_but_leaves_token_live_is_listed(self):
        """A revoke that raises nothing but leaves the token live still counts as not revoked (lookup confirms)."""
        from unittest import mock
        Hook(self, {("write", 1)})
        with mock.patch.object(type(self.control), "revoke_token", lambda _self, _token: None):
            msg = self.refused("token", "issue-batch", self.t, "--employees", self.csv, "--out-dir", self.d)
        self.assertFalse(os.path.lexists(self.d))
        self.assertNotIn("rly_", msg)
        live = self.live()
        self.assertEqual(len(live), 2)
        self.assertIn("revoked 0 of 2 tokens this run issued", msg)
        self.assertIn("STILL LIVE", msg)
        self.assertEqual(len(re.findall(r"token revoke-id", msg)), 2)
        for t in live:
            self.assertIn("token revoke-id %s %s" % (self.t, t["id"]), msg)

    def test_revoke_id_refuses_unknown_other_tenant_and_revoked(self):
        other = self.control.add_tenant("bravo")
        tok = self.control.issue_token(other, "relay", E1, host="h")
        tid = self.control.lookup(tok)["token_id"]
        msg = self.refused("token", "revoke-id", self.t, tid)
        self.assertIn("not a live token", msg)
        self.assertIsNotNone(self.control.lookup(tok))
        self.assertEqual(self.run_cli("token", "revoke-id", other, tid), "%s\trevoked\n" % tid)
        self.assertIsNone(self.control.lookup(tok))
        self.refused("token", "revoke-id", other, tid)
        self.refused("token", "revoke-id", other, "k_0000000000000000")
        tok2 = self.control.issue_token(other, "relay", E2, host="h")
        msg = self.refused("token", "revoke-id", other, tok2)   # the token text itself: refused, never echoed
        self.assertIn("not the token", msg)
        self.assertNotIn(tok2, msg)
        self.assertNotIn("rly_", msg)
        self.assertIsNotNone(self.control.lookup(tok2))


class IssueBatchSqlite(IssueBatchBase, RelayCase):
    def setUp(self):
        RelayCase.setUp(self)
        IssueBatchBase.setUp(self)

    def run_cli(self, *argv):
        out = io.StringIO()
        cli.main(["--data", self.data_dir] + list(argv), out=out, stdin=io.StringIO(""))
        return out.getvalue()

    def where_text(self):
        return "--data %s" % self.data_dir

    def test_grant_batch_needs_postgres(self):
        msg = self.refused("grant-batch", self.t, "--employees", self.csv, "--company", "read")
        self.assertIn("needs Postgres", msg)


class IssueBatchPostgres(IssueBatchBase, RelayCase):
    backend = "postgres"

    def setUp(self):
        RelayCase.setUp(self)
        self.conninfo = os.path.join(self.data_dir, "conninfo")
        with open(self.conninfo, "w") as fh:
            fh.write(self.control.conninfo + "\n")   # the owner login RelayCase migrated with
        os.chmod(self.conninfo, 0o600)
        IssueBatchBase.setUp(self)

    def run_cli(self, *argv):
        out = io.StringIO()
        cli.main(["--pg-conninfo-file", self.conninfo] + list(argv), out=out, stdin=io.StringIO(""))
        return out.getvalue()

    def where_text(self):
        return "--pg-conninfo-file %s" % self.conninfo


class GrantBatch(RelayCase):
    backend = "postgres"
    _postgres = p3b.OnPostgres._postgres
    cli = p3b.OnPostgres.cli

    def setUp(self):
        self.E = engine()
        if self.E is None or not hasattr(self.E["service"], "open_server_project"):
            self.skipTest("set SYNTHETIC_SRC to a noteling/synthetic checkout at the PROJECTS_PIN commit (OSP)")
        RelayCase.setUp(self)
        self.t = self.control.add_tenant("acme")
        self.tmp = tempfile.mkdtemp(prefix="cd4b-g-")
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.csv = write_csv(self.tmp, ROWS)

    def grants(self, name):
        if name == "company":
            st = self.E["service"].open_company(self.owner_dsn, self.t)
        else:
            st = self.E["service"].open_server_project(self.owner_dsn, self.t, name)
        try:
            return {g["employee"]: g["mode"] for g in st.grants()}
        finally:
            st.close()

    def refused(self, *argv):
        with self.assertRaises(SystemExit) as cm:
            self.cli(*argv)
        return str(cm.exception)

    def ready(self):
        self.cli("company", "add", self.t)
        self.cli("project", "add", self.t, "p1")
        self.cli("project", "add", self.t, "p2")

    def test_grants_then_unchanged_then_changed(self):
        self.ready()
        argv = ("grant-batch", self.t, "--employees", self.csv, "--company", "read", "--project", "p1:write",
                "--project", "p2:read")
        out = self.cli(*argv)
        for person, e in ROWS:
            for name, mode in (("company", "read"), ("p1", "write"), ("p2", "read")):
                self.assertIn("%s\t%s\t%s\t%s\tgranted\n" % (person, e, name, mode), out)
        self.assertIn("granted 4 employees on company=read, p1=write, p2=read\n", out)
        want = {e: "read" for _p, e in ROWS}
        self.assertEqual(self.grants("company"), want)
        self.assertEqual(self.grants("p1"), {e: "write" for _p, e in ROWS})
        self.assertEqual(self.grants("p2"), want)
        again = self.cli(*argv)
        self.assertEqual(again.count("\tunchanged\n"), 12, again)
        self.assertNotIn("\tgranted\n", again)
        changed = self.cli("grant-batch", self.t, "--employees", self.csv, "--company", "write")
        self.assertEqual(changed.count("\tcompany\twrite\tchanged from read\n"), 4, changed)
        self.assertEqual(self.grants("company"), {e: "write" for _p, e in ROWS})
        self.assertEqual(self.grants("p1"), {e: "write" for _p, e in ROWS})   # untouched by a company-only run
        # CD5c c3: on purpose, a batch asking read no longer lowers write (CD4b printed `changed from write`)
        kept = self.cli("grant-batch", self.t, "--employees", self.csv, "--company", "read")
        self.assertEqual(kept.count("\tcompany\tread\tkept write (asked read)\n"), 4, kept)
        self.assertNotIn("changed from write", kept)
        self.assertEqual(self.grants("company"), {e: "write" for _p, e in ROWS})

    def test_every_log_checked_before_any_grant(self):
        self.cli("project", "add", self.t, "p1")
        msg = self.refused("grant-batch", self.t, "--employees", self.csv, "--company", "read", "--project",
                           "p1:write")
        self.assertIn("no company log", msg)
        self.assertIn("nothing was granted", msg)
        self.assertEqual(self.grants("p1"), {})
        self.cli("company", "add", self.t)
        msg = self.refused("grant-batch", self.t, "--employees", self.csv, "--company", "read", "--project",
                           "p1:write", "--project", "p9:read")
        self.assertIn("no project p9", msg)
        self.assertIn("nothing was granted", msg)
        self.assertEqual(self.grants("company"), {})
        self.assertEqual(self.grants("p1"), {})
        msg = self.refused("grant-batch", "t_0000000000000000", "--employees", self.csv, "--company", "read")
        self.assertIn("no such tenant", msg)

    def test_bad_project_specs_and_rows_refused(self):
        self.ready()
        for spec, text in (("p1", "NAME:read"), ("p1:admin", "NAME:read"), ("company:read", "not company"),
                           ("Bad Name:read", "project name")):
            msg = self.refused("grant-batch", self.t, "--employees", self.csv, "--company", "read", "--project", spec)
            self.assertIn(text, msg, spec)
            self.assertIn("nothing was granted", msg)
        msg = self.refused("grant-batch", self.t, "--employees", self.csv, "--company", "read", "--project", "p1:read",
                           "--project", "p1:write")
        self.assertIn("twice", msg)
        bad = write_csv(self.tmp, [("ann", E1), ("bob", "nope")], name="bad.csv")
        msg = self.refused("grant-batch", self.t, "--employees", bad, "--company", "read")
        self.assertIn("line 3:", msg)
        self.assertIn("nothing was granted", msg)
        self.assertEqual(self.grants("company"), {})

    def test_stops_at_first_error_and_rerun_completes(self):
        self.ready()
        hook = Hook(self, set())
        target = {"n": 0}

        def fail_on_fifth(stage, index):   # the 5th grant made: row 2 (ann, E2) on p1, after its company grant
            hook.calls.append((stage, index))
            target["n"] += 1
            if target["n"] == 5:
                raise RuntimeError("database went away")
        batch.FAULT_HOOK = fail_on_fifth
        argv = ("grant-batch", self.t, "--employees", self.csv, "--company", "read", "--project", "p1:write",
                "--project", "p2:read")
        msg = self.refused(*argv)
        self.assertIn("stopped at line 3 (ann, %s) on p1: database went away" % E2, msg)
        self.assertIn("rows done: line 2 %s\n" % E1, msg)
        self.assertIn("fix that (database went away), then rerun the same command", msg)
        self.assertEqual(self.grants("company"), {E1: "read", E2: "read"})
        self.assertEqual(self.grants("p1"), {E1: "write"})
        batch.FAULT_HOOK = None
        out = self.cli(*argv)
        self.assertIn("ann\t%s\tcompany\tread\tunchanged\n" % E2, out)
        self.assertIn("ann\t%s\tp1\twrite\tgranted\n" % E2, out)
        self.assertEqual(out.count("\tunchanged\n"), 4, out)
        self.assertEqual(self.grants("p2"), {e: "read" for _p, e in ROWS})


if __name__ == "__main__":
    unittest.main()
