"""P0 r1 S3 through the HTTP app and the operator CLI: leases between relay copies, --lease-s, the clock check
(503, serve refusal), retention and purge commands, and the Postgres connection file (d1). The RelayCase classes
here also run on Postgres via tests/test_http_postgres.py."""
import io
import os
import shutil
import tempfile
import unittest
from datetime import timedelta
from unittest import mock

from relay import app as app_mod
from relay import cli
from relay.storage.sqlite import SqliteStorage, SqliteTenant

from tests.helpers import A1, A2, RelayCase, bearer, call, env, msg_id
from tests.pgcluster import PgDatabase


def ids(page):
    return [e["id"] for e in page["envelopes"]]


class LeaseOverHttpTest(RelayCase):
    def setUp(self):
        super(LeaseOverHttpTest, self).setUp()
        self.t = self.tenant("Alpha")

    def pickup(self, app, token):
        resp = call(app, "GET", "/v1/inbox", headers=bearer(token), query="limit=50")
        self.assertEqual(resp.code, 200, resp.body)
        return resp.json()

    def test_a_second_copy_does_not_get_what_the_first_leased_until_the_lease_ends(self):
        self.send_ok(self.t[A1], [env(1, A1, A2), env(2, A1, A2)])
        other = self.another_app(clock=lambda: self.now, rate_per_s=1000.0, burst=1000.0)
        self.assertEqual(ids(self.pickup(self.app, self.t[A2])), [msg_id(1), msg_id(2)])
        self.advance(seconds=59)
        self.assertEqual(ids(self.pickup(other, self.t[A2])), [])
        self.ack(self.t[A2], [{"id": msg_id(1), "result": "accepted", "event_id": "event-1"}])
        self.advance(seconds=1)
        self.assertEqual(ids(self.pickup(other, self.t[A2])), [msg_id(2)])

    def test_the_lease_length_is_the_apps(self):
        short = self.another_app(clock=lambda: self.now, rate_per_s=1000.0, burst=1000.0, lease_s=5)
        self.send_ok(self.t[A1], [env(1, A1, A2)])
        self.assertEqual(ids(self.pickup(short, self.t[A2])), [msg_id(1)])
        self.advance(seconds=4)
        self.assertEqual(ids(self.pickup(short, self.t[A2])), [])
        self.advance(seconds=1)
        self.assertEqual(ids(self.pickup(short, self.t[A2])), [msg_id(1)])

    def test_a_bad_lease_length_is_refused_at_start(self):
        for bad in (0, 3601, "60", True):
            with self.assertRaises(ValueError):
                self.another_app(lease_s=bad)

    def test_each_copy_has_its_own_id(self):
        other = self.another_app()
        self.assertNotEqual(self.app.copy_id, other.copy_id)
        self.assertRegex(self.app.copy_id, r"^.{1,40}:[0-9]+:[0-9a-f]{8}$")

    def test_the_lease_holder_is_the_copy(self):
        self.send_ok(self.t[A1], [env(1, A1, A2)])
        self.pickup(self.app, self.t[A2])
        if self.backend == "postgres":
            holder = self.control.conn.execute("SELECT lease_holder FROM messages WHERE id = %s",
                                               (msg_id(1),)).fetchone()[0]
        else:
            store = self.open_store(self.t["tenant"])
            holder = store.conn.execute("SELECT lease_holder FROM envelopes WHERE id = ?", (msg_id(1),)).fetchone()[0]
        self.assertEqual(holder, self.app.copy_id)


class ClockTest(RelayCase):
    def setUp(self):
        super(ClockTest, self).setUp()
        self.t = self.tenant("Alpha")

    def code(self):
        return call(self.app, "GET", "/v1/inbox", headers=bearer(self.t[A1])).code

    def test_a_copy_whose_clock_is_off_answers_503_until_it_is_back(self):
        mono = [1000.0]
        skews = [0.0]
        with mock.patch.object(type(self.app.control), "check_clock", lambda s, now: skews[0]), \
                mock.patch.object(app_mod.time, "monotonic", lambda: mono[0]):
            self.assertEqual(self.code(), 200)
            skews[0] = 5.5
            self.assertEqual(self.code(), 200)          # measured at most once a minute
            mono[0] += 60
            resp = call(self.app, "GET", "/v1/inbox", headers=bearer(self.t[A1]))
            self.assertEqual(resp.code, 503)
            self.assertIn("clock", resp.json()["error"])
            self.assertEqual(resp.headers.get("Retry-After"), "60")
            skews[0] = -5.5
            mono[0] += 60
            self.assertEqual(self.code(), 503)
            skews[0] = 5.0
            mono[0] += 60
            self.assertEqual(self.code(), 200)

    def test_the_clock_check_uses_the_wall_clock_not_the_mail_clock(self):
        seen = []
        with mock.patch.object(type(self.app.control), "check_clock", lambda s, now: seen.append(now) or 0.0):
            self.app.skew(force=True)
        self.assertGreater(abs((seen[0] - self.now).total_seconds()), 3600)  # the test clock is T0, far in the past

    def test_the_rate_limit_is_kept_in_the_database(self):
        self.assertFalse(hasattr(app_mod, "RateLimiter"))
        calls = []
        real = type(self.app.control).rate_take
        with mock.patch.object(type(self.app.control), "rate_take",
                               lambda s, *a: calls.append(a) or real(s, *a)):
            self.assertEqual(self.code(), 200)
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][1:], (self.now, 1000.0, 1000.0))


def run(data, *argv, stdin=""):
    out = io.StringIO()
    cli.main(["--data", data] + list(argv), out=out, stdin=io.StringIO(stdin))
    return out.getvalue()


class RetentionCliTest(unittest.TestCase):
    def setUp(self):
        self.data = tempfile.mkdtemp(prefix="relay-s3-cli-")
        self.addCleanup(shutil.rmtree, self.data, True)
        self.tenant = run(self.data, "tenant", "add", "Alpha").strip()

    def test_retention_set_shown_and_cleared(self):
        self.assertIn("\tretention keep", run(self.data, "tenant", "list"))
        self.assertEqual(run(self.data, "tenant", "retention", self.tenant, "30"),
                         "%s\tretention 30 days\n" % self.tenant)
        self.assertIn("\tretention 30 days", run(self.data, "tenant", "list"))
        run(self.data, "tenant", "retention", self.tenant, "keep")
        self.assertIn("\tretention keep", run(self.data, "tenant", "list"))

    def test_bad_retention_is_refused(self):
        for bad in ("0", "-1", "x", "1.5", "36501"):
            with self.assertRaises(SystemExit):
                run(self.data, "tenant", "retention", self.tenant, bad)
        with self.assertRaises(SystemExit):
            run(self.data, "tenant", "retention", "t_0000000000000000", "5")

    def done_message(self):
        storage = SqliteStorage(self.data)
        try:
            storage.add_route(self.tenant, A1, A2)
            view = storage.tenant(self.tenant)
            import json
            from tests.helpers import T0
            view.send([json.dumps(env(1, A1, A2))], A1, T0)
            view.ack([{"id": msg_id(1), "result": "accepted", "event_id": "event-1"}], A2, T0)
        finally:
            storage.close()

    def count(self):
        store = SqliteTenant(self.data, self.tenant)
        try:
            return store.conn.execute("SELECT count(*) FROM envelopes").fetchone()[0]
        finally:
            store.close()

    def test_sweep_purges_only_with_purge_and_a_retention(self):
        self.done_message()
        run(self.data, "tenant", "retention", self.tenant, "1")
        self.assertEqual(run(self.data, "sweep"), "%s\texpired 0\tpurged 0\n" % self.tenant)
        self.assertEqual(self.count(), 1)
        self.assertEqual(run(self.data, "sweep", "--purge"), "%s\texpired 0\tpurged 1\n" % self.tenant)
        self.assertEqual(self.count(), 0)

    def test_purge_keeps_everything_without_retention(self):
        self.done_message()
        self.assertEqual(run(self.data, "sweep", "--purge"), "%s\texpired 0\tpurged 0\n" % self.tenant)
        self.assertEqual(self.count(), 1)

    def test_serve_refuses_a_clock_off_by_more_than_five_seconds(self):
        served = []
        with mock.patch.object(SqliteStorage, "check_clock", lambda s, now: 6.0), \
                mock.patch("wsgiref.simple_server.make_server", lambda *a: served.append(a)):
            with self.assertRaises(SystemExit) as cm:
                run(self.data, "serve", "--insecure-dev")
        self.assertEqual(served, [])
        self.assertIn("clock", str(cm.exception))

    def test_serve_passes_the_lease(self):
        got = {}

        class Reached(Exception):
            pass

        def fake_make_app(data, **kw):
            got.update(kw)
            raise Reached()
        with mock.patch("relay.app.make_app", fake_make_app), self.assertRaises(Reached):
            run(self.data, "serve", "--insecure-dev", "--lease-s", "17")
        self.assertEqual(got["lease_s"], 17)
        self.assertIsInstance(got["storage"], SqliteStorage)

    def test_data_and_conninfo_are_exclusive_and_one_is_needed(self):
        with self.assertRaises(SystemExit):
            cli.main(["tenant", "list"], out=io.StringIO(), stdin=io.StringIO())
        with self.assertRaises(SystemExit):
            cli.main(["--data", self.data, "--pg-conninfo-file", "/nonexistent", "tenant", "list"],
                     out=io.StringIO(), stdin=io.StringIO())


class ConninfoFileTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="relay-s3-dsn-")
        self.addCleanup(shutil.rmtree, self.dir, True)

    def write(self, name, text, mode=0o600):
        path = os.path.join(self.dir, name)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
        with os.fdopen(fd, "w") as fh:
            fh.write(text)
        os.chmod(path, mode)
        return path

    def test_an_owner_only_file_is_read(self):
        self.assertEqual(cli.read_conninfo(self.write("ok", "host=/tmp/x dbname=relay user=relay_app\n")),
                         "host=/tmp/x dbname=relay user=relay_app")

    def test_a_file_others_may_read_is_refused(self):
        for n, mode in enumerate((0o640, 0o604, 0o620)):
            with self.assertRaisesRegex(ValueError, "0600"):
                cli.read_conninfo(self.write("open%d" % n, "dbname=relay", mode))

    def test_a_symlink_is_refused(self):
        target = self.write("target", "dbname=relay")
        link = os.path.join(self.dir, "link")
        os.symlink(target, link)
        with self.assertRaises(ValueError):
            cli.read_conninfo(link)

    def test_a_directory_or_a_missing_file_is_refused(self):
        with self.assertRaises(ValueError):
            cli.read_conninfo(self.dir)
        with self.assertRaises(ValueError):
            cli.read_conninfo(os.path.join(self.dir, "missing"))

    def test_empty_or_several_lines_are_refused(self):
        for n, text in enumerate(("", "  \n", "dbname=relay\nuser=x\n")):
            with self.assertRaisesRegex(ValueError, "one line"):
                cli.read_conninfo(self.write("t%d" % n, text))

    def test_the_cli_reports_a_bad_file_without_a_traceback(self):
        path = self.write("open", "dbname=relay", 0o644)
        with self.assertRaises(SystemExit) as cm:
            cli.main(["--pg-conninfo-file", path, "tenant", "list"], out=io.StringIO(), stdin=io.StringIO())
        self.assertIn("0600", str(cm.exception))


class PostgresCliTest(PgDatabase):
    """The operator CLI and migrate on Postgres through --pg-conninfo-file (d1)."""

    migrate = False

    def conninfo(self, dsn, name):
        path = os.path.join(self.tmp, name)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as fh:
            fh.write(dsn + "\n")
        return path

    def setUp(self):
        PgDatabase.setUp(self)
        self.tmp = tempfile.mkdtemp(prefix="relay-s3-pgcli-")
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.owner_file = self.conninfo(self.owner_dsn, "owner")
        self.app_file = self.conninfo(self.app_dsn, "app")

    def run_as(self, path, *argv):
        out = io.StringIO()
        cli.main(["--pg-conninfo-file", path] + list(argv), out=out, stdin=io.StringIO())
        return out.getvalue()

    def test_owner_migrates_and_runs_the_operator_commands(self):
        from relay.storage import postgres as pg
        with self.assertRaises(SystemExit):              # not migrated yet: refused, nothing created
            self.run_as(self.owner_file, "tenant", "list")
        self.assertEqual(self.run_as(self.owner_file, "migrate"), "schema version %d\n" % pg.MIGRATIONS[-1][0])
        tenant = self.run_as(self.owner_file, "tenant", "add", "Alpha").strip()
        self.assertIn("\tretention keep", self.run_as(self.owner_file, "tenant", "list"))
        self.run_as(self.owner_file, "tenant", "retention", tenant, "9")
        self.assertIn("\tretention 9 days", self.run_as(self.owner_file, "tenant", "list"))
        self.run_as(self.owner_file, "route", "add", tenant, A1, A2)
        self.assertIn("%s\t%s" % (A1, A2), self.run_as(self.owner_file, "route", "list", tenant))
        self.assertIn("%s\texpired 0\tpurged 0" % tenant, self.run_as(self.owner_file, "sweep", "--purge"))
        self.assertTrue(self.owner().partitions())

    def test_the_app_login_cannot_purge_or_run_operator_commands(self):
        self.run_as(self.owner_file, "migrate")
        tenant = self.run_as(self.owner_file, "tenant", "add", "Alpha").strip()
        self.assertIn("%s\texpired 0\tpurged 0" % tenant, self.run_as(self.app_file, "sweep"))
        with self.assertRaises(SystemExit):
            self.run_as(self.app_file, "sweep", "--purge")
        with self.assertRaises(Exception):
            self.run_as(self.app_file, "tenant", "retention", tenant, "5")

    def test_serve_opens_postgres_with_the_app_login(self):
        self.run_as(self.owner_file, "migrate")
        got = {}

        class Reached(Exception):
            pass

        def fake_make_app(data, **kw):
            got.update(kw)
            got["skew"] = kw["storage"].check_clock(__import__("relay").tenancy._now())
            raise Reached()
        with mock.patch("relay.app.make_app", fake_make_app), self.assertRaises(Reached):
            self.run_as(self.app_file, "serve", "--insecure-dev")
        self.assertEqual(got["storage"].backend, "postgres")
        self.assertFalse(got["storage"].is_owner)
        self.assertLess(abs(got["skew"]), 5)
        got["storage"].close()


if __name__ == "__main__":
    unittest.main()
