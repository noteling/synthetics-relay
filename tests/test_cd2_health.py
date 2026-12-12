"""Corp deploy CD2: GET /v1/health, the probe a load balancer or IT's monitor calls (ruling e2, Codex 12-12).

No token. The answer names nothing about tenants: no tenant ids, no counts, no names, no employee or project
names. It says whether this copy can serve: the relay schema in the database equals this relay's migrations, this
copy's clock agrees with the database's, and, when the project routes are on, the project schema equals the engine's
at PROJECTS_PIN. 200 {"ok": true, ...} when all hold; 503 {"ok": false, "error": <reason code>} with Retry-After
otherwise. Reason codes: store_unavailable, schema_behind, schema_mismatch, clock_skew, project_schema_behind,
project_schema_mismatch. The body always has the same keys: ok, error, schema, projects ("on" | "disabled"),
project_schema, pin (the PROJECTS_PIN commit), pin_files and engine_version (CD4b, tests/test_cd4b_pin.py). A driver's message (it can name the host and the login) never
appears. Every other method is 405 with Allow: GET. The result is kept per copy for HEALTH_CACHE_S, so an
unauthenticated caller cannot make each probe open database connections.
"""
import io
import json
import sys
import unittest
from unittest import mock

from relay import app as relay_app
from relay import projects
from relay.storage import postgres as pg_backend
from tests.helpers import A1, RelayCase, bearer, call

psycopg = pg_backend.psycopg
KEYS = {"ok", "error", "schema", "projects", "project_schema", "pin", "pin_files", "engine_version"}


def health(app, method="GET", headers=None):
    resp = call(app, method, "/v1/health", headers=headers)
    return resp, (json.loads(resp.body.decode("utf-8")) if resp.body else None)


def quiet(fn, *a, **kw):
    err = io.StringIO()
    real, sys.stderr = sys.stderr, err
    try:
        return fn(*a, **kw), err.getvalue()
    finally:
        sys.stderr = real


class HealthSqlite(RelayCase):
    def setUp(self):
        super().setUp()
        self.toks = self.tenant("acme-secret-tenant")
        self.app.health_cache_s = 0

    def latest(self):
        return self.app.control.migrations[-1][0]

    def test_ok_without_a_token(self):
        resp, body = health(self.app)
        self.assertEqual(resp.code, 200, resp.body)
        self.assertEqual(set(body), KEYS)
        self.assertIs(body["ok"], True)
        self.assertIsNone(body["error"])
        self.assertEqual(body["schema"], self.latest())
        self.assertEqual(body["projects"], "disabled")       # SQLite: project memory needs Postgres
        self.assertIsNone(body["project_schema"])
        self.assertEqual(body["pin"], projects.read_pin()[0])
        self.assertEqual(resp.headers.get("Cache-Control"), "no-store")

    def test_names_no_tenant_data(self):
        resp, _ = health(self.app, headers=bearer(self.toks[A1]))
        text = resp.body.decode("utf-8")
        self.assertEqual(resp.code, 200)
        for word in ("acme", self.toks["tenant"], A1, "host-"):
            self.assertNotIn(word, text)

    def test_a_token_is_neither_needed_nor_checked(self):
        resp, _ = health(self.app, headers=bearer("r1_" + "x" * 43))
        self.assertEqual(resp.code, 200, resp.body)

    def test_other_methods_are_405(self):
        for method in ("POST", "PUT", "DELETE", "HEAD"):
            with self.subTest(method=method):
                resp = call(self.app, method, "/v1/health")
                self.assertEqual(resp.code, 405)
                self.assertEqual(resp.headers.get("Allow"), "GET")

    def test_only_the_exact_path(self):
        self.assertEqual(call(self.app, "GET", "/v1/health/x").code, 404)
        self.assertEqual(call(self.app, "GET", "/v1/healthz").code, 404)

    def test_the_mail_routes_still_need_a_token(self):
        self.assertEqual(call(self.app, "GET", "/v1/status", query="ids=x").code, 401)

    def check_503(self, resp, body, code, retry="5"):
        self.assertEqual(resp.code, 503, resp.body)
        self.assertEqual(set(body), KEYS)
        self.assertIs(body["ok"], False)
        self.assertEqual(body["error"], code)
        self.assertEqual(resp.headers.get("Retry-After"), retry)

    def applied_plus(self, extra):
        real = dict(self.app.control._applied())
        real.update(extra)
        return mock.patch.object(self.app.control, "_applied", return_value=real)

    def test_schema_behind(self):
        real = dict(self.app.control._applied())
        del real[self.latest()]
        with mock.patch.object(self.app.control, "_applied", return_value=real):
            resp, body = health(self.app)
        self.check_503(resp, body, "schema_behind")
        self.assertEqual(body["schema"], self.latest() - 1)

    def test_schema_newer_than_this_relay(self):
        with self.applied_plus({self.latest() + 1: "0" * 64}):
            resp, body = health(self.app)
        self.check_503(resp, body, "schema_mismatch")
        self.assertEqual(body["schema"], self.latest() + 1)

    def test_schema_changed(self):
        with self.applied_plus({1: "f" * 64}):
            resp, body = health(self.app)
        self.check_503(resp, body, "schema_mismatch")

    def test_clock_skew(self):
        self.app._clock_checked = None
        with mock.patch.object(self.app.control, "check_clock", return_value=relay_app.MAX_SKEW_S + 1.0):
            resp, body = health(self.app)
        self.check_503(resp, body, "clock_skew", retry="60")
        self.assertEqual(body["schema"], self.latest())

    def test_clock_skew_checked_fresh(self):
        """A copy whose last skew check passed still asks the database again on a probe that isn't cached."""
        self.app.skew(force=True)
        with mock.patch.object(self.app.control, "check_clock", return_value=-(relay_app.MAX_SKEW_S + 1.0)):
            resp, body = health(self.app)
        self.check_503(resp, body, "clock_skew", retry="60")

    @unittest.skipIf(psycopg is None, "psycopg is not installed (the 503 maps a psycopg error)")
    def test_store_down_is_503_without_the_driver_message(self):
        with mock.patch.object(self.app.control, "_applied",
                               side_effect=psycopg.OperationalError("connection to secret-host as relay_app failed")):
            (resp, body), err = quiet(health, self.app)
        self.check_503(resp, body, "store_unavailable")
        self.assertIsNone(body["schema"])
        for text in (resp.body.decode("utf-8"), err):
            self.assertNotIn("secret-host", text)
            self.assertNotIn("Traceback", text)
        self.assertIn("OperationalError", err)

    def test_unreadable_pin_still_answers(self):
        with mock.patch.object(projects, "read_pin", side_effect=ValueError("bad pin")):
            resp, body = health(self.app)
        self.assertEqual(resp.code, 200, resp.body)
        self.assertIsNone(body["pin"])

    def test_back_to_ok_after_a_failure(self):
        with self.applied_plus({1: "f" * 64}):
            self.assertEqual(health(self.app)[0].code, 503)
        self.assertEqual(health(self.app)[0].code, 200)


class HealthCache(RelayCase):
    def setUp(self):
        super().setUp()
        self.app.health_cache_s = 30.0

    def test_probes_within_the_window_reuse_one_check(self):
        tick = [100.0]
        with mock.patch.object(relay_app.time, "monotonic", side_effect=lambda: tick[0]):
            with mock.patch.object(self.app.control, "_applied", wraps=self.app.control._applied) as spy:
                self.assertEqual(health(self.app)[0].code, 200)
                tick[0] += 10.0
                self.assertEqual(health(self.app)[0].code, 200)
                self.assertEqual(spy.call_count, 1)
                tick[0] += 25.0
                self.assertEqual(health(self.app)[0].code, 200)
                self.assertEqual(spy.call_count, 2)

    def test_a_failure_is_cached_too(self):
        tick = [100.0]
        bad = dict(self.app.control._applied())
        bad[1] = "f" * 64
        with mock.patch.object(relay_app.time, "monotonic", side_effect=lambda: tick[0]):
            with mock.patch.object(self.app.control, "_applied", return_value=bad):
                self.assertEqual(health(self.app)[0].code, 503)
            tick[0] += 1.0
            self.assertEqual(health(self.app)[0].code, 503)
            tick[0] += 30.0
            self.assertEqual(health(self.app)[0].code, 200)

    def test_default_window(self):
        app = self.another_app()
        self.assertEqual(app.health_cache_s, relay_app.HEALTH_CACHE_S)
        self.assertTrue(0 < relay_app.HEALTH_CACHE_S <= 5)


class HealthPostgresRelay(RelayCase):
    """Relay schema on Postgres, no engine: the projects stay disabled, health is about the relay schema."""

    backend = "postgres"

    def setUp(self):
        # No engine here, whatever an earlier test put on sys.path (the full suite imports it via SYNTHETIC_SRC).
        no_engine = mock.patch.object(projects, "load_engine", return_value=(None, "no engine in this test"))
        no_engine.start()
        self.addCleanup(no_engine.stop)
        super().setUp()
        self.app.health_cache_s = 0

    def test_ok_on_postgres(self):
        resp, body = health(self.app)
        self.assertEqual(resp.code, 200, resp.body)
        self.assertEqual(body["projects"], "disabled")
        self.assertEqual(body["schema"], pg_backend.MIGRATIONS[-1][0])

    def test_server_gone_is_503(self):
        """The app login's connection is terminated by the server: store_unavailable, then ok after reconnect."""
        self.assertEqual(health(self.app)[0].code, 200)
        from tests import pgcluster
        db = dict(p.split("=", 1) for p in self._pg_app_dsn.split())["dbname"]
        with pgcluster.require().connect(db) as conn:
            conn.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = %s "
                         "AND datname = current_database()", (pg_backend.APP_ROLE,))
        (resp, body), err = quiet(health, self.app)
        self.assertEqual(resp.code, 503, resp.body)
        self.assertEqual(body["error"], "store_unavailable")
        self.assertEqual(health(self.app)[0].code, 200)


class HealthProjects(RelayCase):
    """Both schemas on Postgres and the engine at PROJECTS_PIN (SYNTHETIC_SRC): the project schema counts too."""

    backend = "postgres"

    def _postgres(self):
        from relay.storage import postgres as rpg
        from tests import pgcluster
        cluster = pgcluster.require()
        db = cluster.new_database()
        self.addCleanup(cluster.drop_database, db)
        with cluster.connect(db) as conn:
            for statement in self.E["pg"].BOOTSTRAP_SQL:
                conn.execute(statement)
        owner = rpg.PostgresStorage(cluster.dsn(db, rpg.OWNER_ROLE), migrating=True)
        self.addCleanup(owner.close)
        owner.migrate()
        boot = self.E["pg"].PostgresProjectBackend(cluster.dsn(db, rpg.OWNER_ROLE), "t-admin", "boot", migrating=True)
        try:
            boot.migrate()
        finally:
            boot.close()
        self.control = owner
        self.cluster, self.db = cluster, db
        self._pg_app_dsn = cluster.dsn(db, rpg.APP_ROLE)
        self.app = relay_app.make_app(None, clock=lambda: self.now, storage=rpg.PostgresStorage(self._pg_app_dsn))
        self.addCleanup(self.app.close)

    def setUp(self):
        from tests.test_p3b_projects import engine
        self.E = engine()
        if self.E is None:
            self.skipTest("set SYNTHETIC_SRC to a noteling/synthetic checkout at the PROJECTS_PIN commit")
        RelayCase.setUp(self)
        self.app.health_cache_s = 0
        self.latest = self.E["pg"].MIGRATIONS[-1][0]

    def admin_sql(self, sql):
        with self.cluster.connect(self.db) as conn:
            conn.execute(sql)

    def test_ok_with_projects_on(self):
        resp, body = health(self.app)
        self.assertEqual(resp.code, 200, resp.body)
        self.assertEqual(body["projects"], "on")
        self.assertEqual(body["project_schema"], self.latest)
        self.assertEqual(body["pin"], projects.read_pin()[0])

    def test_project_schema_behind(self):
        self.admin_sql("DELETE FROM projects.schema_migrations WHERE version = %d" % self.latest)
        resp, body = health(self.app)
        self.assertEqual(resp.code, 503, resp.body)
        self.assertEqual(body["error"], "project_schema_behind")
        self.assertEqual(body["project_schema"], self.latest - 1)
        self.assertEqual(body["projects"], "on")

    def test_project_schema_never_made(self):
        """The engine is installed but nobody ran `project migrate`: no projects schema at all. That is behind, not a
        crash: 503 project_schema_behind, and the routes still count as on."""
        self.admin_sql("DROP SCHEMA projects CASCADE")
        (resp, body), err = quiet(health, self.app)
        self.assertEqual(resp.code, 503, resp.body)
        self.assertEqual(body["error"], "project_schema_behind")
        self.assertIsNone(body["project_schema"])
        self.assertEqual(body["projects"], "on")
        self.assertEqual(set(body), KEYS)

    def test_project_schema_changed(self):
        self.admin_sql("UPDATE projects.schema_migrations SET sha256 = '%s' WHERE version = 1" % ("f" * 64))
        resp, body = health(self.app)
        self.assertEqual(resp.code, 503, resp.body)
        self.assertEqual(body["error"], "project_schema_mismatch")

    def test_project_schema_newer(self):
        self.admin_sql("INSERT INTO projects.schema_migrations (version, name, sha256, applied_at) "
                       "VALUES (%d, 'future', '%s', now())" % (self.latest + 1, "0" * 64))
        resp, body = health(self.app)
        self.assertEqual(resp.code, 503, resp.body)
        self.assertEqual(body["error"], "project_schema_mismatch")

    def test_the_probe_writes_nothing(self):
        def rows():
            with self.cluster.connect(self.db) as conn:
                return conn.execute("SELECT count(*) FROM projects.projects").fetchone()[0]
        before = rows()
        self.assertEqual(health(self.app)[0].code, 200)
        self.assertEqual(rows(), before)

    def test_pin_mismatch_disables_projects_but_mail_is_healthy(self):
        self.app.projects = projects.Mount(self.app.control, pin=self.bad_pin())
        resp, body = health(self.app)
        self.assertEqual(resp.code, 200, resp.body)
        self.assertEqual(body["projects"], "disabled")
        self.assertIsNone(body["project_schema"])

    def bad_pin(self):
        import os
        import tempfile
        commit, files = projects.read_pin()
        fd, path = tempfile.mkstemp(prefix="cd2-pin-")
        self.addCleanup(os.remove, path)
        with os.fdopen(fd, "w") as fh:
            fh.write("commit %s\n" % commit)
            name = sorted(files)[0]
            fh.write("file %s %s\n" % (name, "0" * 64))
        return path


if __name__ == "__main__":
    unittest.main()
