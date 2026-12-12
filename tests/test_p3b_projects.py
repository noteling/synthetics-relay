"""Storage P3b: the project memory routes (/v1/project..., /v1/runs/...) mounted from the engine (relay/projects.py).

Without the engine or Postgres: a SQLite relay answers 404 projects_disabled after the usual token check, the pin file
parses, and a changed or missing engine file is refused. With SYNTHETIC_SRC (a noteling/synthetic checkout or archive
at the PROJECTS_PIN commit): the pin matches it. With SYNTHETIC_SRC and the private cluster (RELAY_TEST_PG_BIN): the
routes end to end on one database holding both schemas, relay and projects. Tenant and employee come from the token
only; author, grants, the run fence and keyed replay are the engine's rules seen through the relay; the relay's own
limits (body cap, rate bucket, clock check) apply to these routes too; a database that can't serve gives 503; and the
engine's own client (RemoteProject, RunLease) talks to a real HTTP server running this app.
"""
import hashlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
from datetime import timedelta
from pathlib import Path
from wsgiref import simple_server

from relay import projects
from relay.app import App, MAX_BYTES, make_app
from tests.helpers import A1, A2, A3, RelayCase, bearer, call, env

SRC = os.environ.get("SYNTHETIC_SRC")
if SRC and SRC not in sys.path:
    sys.path.insert(0, SRC)


def engine():
    """The engine modules, or None when SYNTHETIC_SRC doesn't give a P3a engine."""
    if not SRC:
        return None
    try:
        from synthetics import projectservice, remoteproject, runlease
        from synthetics.projects import ProjectError, ProjectStore
        from synthetics.projectstore import postgres as epg
    except ImportError:
        return None
    return {"service": projectservice, "remote": remoteproject, "lease": runlease, "ProjectError": ProjectError,
            "ProjectStore": ProjectStore, "pg": epg}


def post(topic="t", body="b"):
    return {"kind": "post", "body": {"topic": topic, "body": body}}


def capture(home, text="please build it", src="fieldpost", role="human", via=None):
    cap = {"mode": "tag", "binding_id": None}
    if via is not None:
        cap["via"] = via
    return {"kind": "source", "bytes": text,
            "body": {"origin": {"home": home, "event_id": "event-x", "source": src, "role": role, "sender": "david",
                                "auth": {"channel": "fieldpost"}}, "capture": cap, "quote_source": "event"}}


def claim(src_id):
    return {"kind": "intent", "body": {"title": "Build it", "claims": [{"cid": "c1", "text": "build it"}],
                                       "sources": [src_id]}}


def jcall(app, method, path, token=None, body=None, query="", raw=None, ctype="application/json"):
    data = raw if raw is not None else (json.dumps(body).encode("utf-8") if body is not None else b"")
    environ = {
        "REQUEST_METHOD": method, "PATH_INFO": path, "QUERY_STRING": query, "SERVER_NAME": "test",
        "SERVER_PORT": "80", "SERVER_PROTOCOL": "HTTP/1.1", "REMOTE_ADDR": "127.0.0.1", "wsgi.version": (1, 0),
        "wsgi.url_scheme": "http", "wsgi.input": io.BytesIO(data), "wsgi.errors": io.StringIO(),
        "wsgi.multithread": False, "wsgi.multiprocess": False, "wsgi.run_once": False,
        "CONTENT_LENGTH": str(len(data)),
    }
    if data and ctype:
        environ["CONTENT_TYPE"] = ctype
    if token:
        environ["HTTP_AUTHORIZATION"] = "Bearer " + token
    got = {}

    def start_response(status, headers, exc_info=None):
        got["status"], got["headers"] = status, dict(headers)

    out = b"".join(app(environ, start_response))
    return int(got["status"].split()[0]), json.loads(out.decode("utf-8")), got["headers"]


# ---- no engine, no Postgres -------------------------------------------------------------------------------------
class Disabled(RelayCase):
    """A SQLite relay: the token is checked first, then every project route is 404 projects_disabled."""

    def test_sqlite_relay_refuses_project_routes_after_the_token_check(self):
        toks = self.tenant("acme")
        for method, path in (("GET", "/v1/project"), ("GET", "/v1/project/p/state"),
                             ("POST", "/v1/project/p/append"), ("POST", "/v1/runs/start")):
            status, payload, _ = jcall(self.app, method, path, body={"run": "r"} if method == "POST" else None)
            self.assertEqual(status, 401, path)
            status, payload, _ = jcall(self.app, method, path, toks[A1], body={"run": "r"} if method == "POST" else None)
            self.assertEqual((status, payload["error"]), (404, "projects_disabled"), path)
            self.assertIn("Postgres", payload["message"])

    def test_message_routes_and_unknown_paths_are_unchanged(self):
        toks = self.tenant("acme")
        res = self.send(toks[A1], [env(1, A1, A2)])
        self.assertEqual(res.code, 200)
        self.assertEqual(call(self.app, "GET", "/v1/projects", headers=bearer(toks[A1])).code, 404)
        self.assertEqual(call(self.app, "GET", "/v1/runs", headers=bearer(toks[A1])).code, 404)
        self.assertEqual(call(self.app, "GET", "/v1/send", headers=bearer(toks[A1])).code, 405)

    def test_rate_bucket_covers_project_routes(self):
        app = make_app(self.data_dir, clock=lambda: self.now, rate_per_s=0.001, burst=1)
        self.addCleanup(app.close)
        toks = self.tenant("acme")
        self.assertEqual(jcall(app, "GET", "/v1/project", toks[A1])[0], 404)
        status, payload, headers = jcall(app, "GET", "/v1/project", toks[A1])
        self.assertEqual(status, 429)
        self.assertIn("Retry-After", headers)


class Pin(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="p3b-pin-")
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_shipped_pin_parses(self):
        commit, files = projects.read_pin()
        self.assertRegex(commit, r"^[0-9a-f]{40}$")
        self.assertEqual(sorted(files), ["synthetics/authority.py", "synthetics/companyjoin.py",
                                         "synthetics/companypush.py", "synthetics/projectlog.py",
                                         "synthetics/projectpush.py",
                                         "synthetics/projects.py",
                                         "synthetics/projectservice.py", "synthetics/projectstore/postgres.py",
                                         "synthetics/roster.py"])
        for digest in files.values():
            self.assertRegex(digest, r"^[0-9a-f]{64}$")

    def test_bad_pin_lines_are_refused(self):
        for text in ("commit abc\nfile a b\n", "commit %s\n" % ("0" * 40), "commit %s\nfile a b\nsurprise\n" % ("0" * 40)):
            p = os.path.join(self.tmp, "PIN")
            with open(p, "w") as fh:
                fh.write(text)
            with self.assertRaises(ValueError):
                projects.read_pin(p)

    def test_check_engine_names_the_missing_or_changed_file(self):
        os.makedirs(os.path.join(self.tmp, "synthetics"))
        with open(os.path.join(self.tmp, "synthetics", "a.py"), "wb") as fh:
            fh.write(b"x = 1\n")
        good = hashlib.sha256(b"x = 1\n").hexdigest()
        self.assertIsNone(projects.check_engine(self.tmp, {"synthetics/a.py": good}))
        self.assertEqual(projects.check_engine(self.tmp, {"synthetics/a.py": "0" * 64}),
                         "synthetics/a.py is missing or differs from PROJECTS_PIN")
        self.assertEqual(projects.check_engine(self.tmp, {"synthetics/a.py": good, "synthetics/b.py": good}),
                         "synthetics/b.py is missing or differs from PROJECTS_PIN")

    def test_postgres_storage_without_the_engine_is_disabled(self):
        class Storage:
            conninfo = "host=/nonexistent dbname=x user=relay_app"
        mount = projects.Mount(Storage())
        real = sys.modules.get("synthetics")
        sys.modules["synthetics"] = None  # import synthetics -> ImportError
        try:
            self.assertFalse(mount.ready())
        finally:
            if real is None:
                del sys.modules["synthetics"]
            else:
                sys.modules["synthetics"] = real
        self.assertIn("not installed", mount.reason)


@unittest.skipUnless(engine(), "set SYNTHETIC_SRC to a noteling/synthetic checkout at the PROJECTS_PIN commit")
class PinParity(unittest.TestCase):
    def setUp(self):
        self.E = engine()

    def test_pin_matches_synthetic_src(self):
        commit, files = projects.read_pin()
        self.assertIsNone(projects.check_engine(SRC, files))
        if os.path.isdir(os.path.join(SRC, ".git")):
            head = subprocess.run(["git", "-C", SRC, "rev-parse", "HEAD"], stdout=subprocess.PIPE,
                                  stdin=subprocess.DEVNULL, check=True).stdout.decode().strip()
            self.assertEqual(head, commit)

    def test_a_changed_engine_is_disabled(self):
        if self.E["pg"].psycopg is None:
            self.skipTest("psycopg is not installed")
        tmp = tempfile.mkdtemp(prefix="p3b-pin-")
        self.addCleanup(shutil.rmtree, tmp, True)
        commit, files = projects.read_pin()
        name = sorted(files)[0]
        pin = os.path.join(tmp, "PIN")
        with open(pin, "w") as fh:
            fh.write("commit %s\n" % commit)
            for n, d in sorted(files.items()):
                fh.write("file %s %s\n" % (n, "f" * 64 if n == name else d))

        class Storage:
            conninfo = "host=/nonexistent dbname=x user=relay_app"
        mount = projects.Mount(Storage(), pin=pin)
        self.assertFalse(mount.ready())
        self.assertEqual(mount.reason, "the installed engine does not match PROJECTS_PIN: %s is missing or "
                                       "differs from PROJECTS_PIN" % name)
        status, payload, _ = mount.serve(None, "GET", "/v1/project", {}, {}, MAX_BYTES)
        self.assertEqual((status, payload["error"]), (404, "projects_disabled"))
        self.assertTrue(projects.Mount(Storage()).ready())  # the shipped pin and SYNTHETIC_SRC agree

    def test_without_the_driver_it_is_disabled(self):
        if self.E["pg"].psycopg is not None:
            self.skipTest("psycopg is installed (this case is the system Python without it)")

        class Storage:
            conninfo = "host=/nonexistent dbname=x user=relay_app"
        mount = projects.Mount(Storage())
        self.assertFalse(mount.ready())
        self.assertIn("psycopg is not installed", mount.reason)

    def test_unreachable_database_is_503_without_the_connection_string(self):
        if self.E["pg"].psycopg is None:
            self.skipTest("psycopg is not installed")
        class Storage:
            conninfo = "host=/nonexistent-p3b-socket-dir dbname=secretdb user=relay_app"

        class Scope:
            token = {"tenant_id": "t_1", "label": A1}
        mount = projects.Mount(Storage())
        stderr = io.StringIO()
        real, sys.stderr = sys.stderr, stderr
        try:
            status, payload, headers = mount.serve(Scope(), "GET", "/v1/project", {}, {}, MAX_BYTES)
        finally:
            sys.stderr = real
        self.assertEqual((status, payload["error"]), (503, "project_store_unavailable"))
        self.assertEqual(dict(headers).get("Retry-After"), "5")
        for text in (json.dumps(payload), stderr.getvalue()):
            self.assertNotIn("secretdb", text)
            self.assertNotIn("nonexistent", text)


# ---- Postgres, both schemas -------------------------------------------------------------------------------------
class OnPostgres(RelayCase):
    """The relay copy holds relay_app; the owner (relay_owner) migrated both schemas and made the project rows."""

    backend = "postgres"

    def _postgres(self):
        from relay.storage import postgres as rpg
        from tests import pgcluster
        cluster = pgcluster.require()
        db = cluster.new_database()
        self.addCleanup(cluster.drop_database, db)
        E = self.E
        with cluster.connect(db) as conn:
            for statement in E["pg"].BOOTSTRAP_SQL:
                conn.execute(statement)
        owner = rpg.PostgresStorage(cluster.dsn(db, rpg.OWNER_ROLE), migrating=True)
        self.addCleanup(owner.close)
        owner.migrate()
        boot = E["pg"].PostgresProjectBackend(cluster.dsn(db, rpg.OWNER_ROLE), "t-admin", "boot", migrating=True)
        try:
            boot.migrate()
        finally:
            boot.close()
        self.control = owner
        self.cluster, self.db = cluster, db
        self.owner_dsn = cluster.dsn(db, rpg.OWNER_ROLE)
        self._pg_app_dsn = cluster.dsn(db, rpg.APP_ROLE)
        self.app = make_app(None, clock=lambda: self.now, rate_per_s=self.rate, burst=self.rate,
                            storage=rpg.PostgresStorage(self._pg_app_dsn))
        self.addCleanup(self.app.close)

    def setUp(self):
        self.E = engine()
        if self.E is None:
            self.skipTest("set SYNTHETIC_SRC to a noteling/synthetic checkout at the PROJECTS_PIN commit")
        RelayCase.setUp(self)
        self.ta = self.tenant("acme", routes=())
        self.tb = self.tenant("bravo", routes=())
        self.ops = self.project(self.ta["tenant"], "p")
        self.ops.grant(A1, "write", by="op")
        self.ops.grant(A3, "read", by="op")

    def project(self, tenant, name):
        tmp = tempfile.mkdtemp(prefix="p3b-ops-")
        self.addCleanup(shutil.rmtree, tmp, True)
        be = self.E["pg"].PostgresProjectBackend(self.owner_dsn, tenant, name, create=True)
        ps = self.E["ProjectStore"](Path(tmp) / name / "memory.sqlite3", name, backend=be)
        self.addCleanup(ps.close)
        return ps

    def req(self, method, path, who=A1, body=None, query="", toks=None):
        return jcall(self.app, method, path, (toks or self.ta)[who], body=body, query=query)[:2]

    def admin_sql(self, sql):
        with self.cluster.connect(self.db) as conn:
            conn.execute(sql)

    def test_round_trip_matches_the_owner_view(self):
        status, out = self.req("POST", "/v1/project/p/append", body={"batch": [post("hello", "world")], "key": "k1"})
        self.assertEqual(status, 200, out)
        self.assertEqual((out["seq_from"], out["seq_to"]), (1, 1))
        entry = self.ops.entries()[0]
        self.assertEqual(entry["author"], A1)
        self.assertEqual(self.req("GET", "/v1/project/p/state"), (200, self.ops.state()))
        status, page = self.req("GET", "/v1/project/p/entries", query="after=0&limit=10")
        self.assertEqual((status, page["head_seq"], [e["id"] for e in page["entries"]]), (200, 1, [entry["id"]]))
        status, found = self.req("GET", "/v1/project/p/search", query="query=hello")
        self.assertEqual((status, found), (200, self.ops.search("hello")))
        status, listing = self.req("GET", "/v1/project")
        self.assertEqual((status, listing["projects"], sorted(listing["heads"])), (200, ["p"], ["p"]))
        self.assertEqual(listing["heads"]["p"]["head_seq"], 1)
        status, meta = self.req("GET", "/v1/project/p")
        self.assertEqual((status, meta["employee"], meta["grant_mode"], meta["head_seq"]), (200, A1, "write", 1))

    def test_author_is_the_tokens_employee(self):
        status, out = self.req("POST", "/v1/project/p/append", body={"batch": [post()], "author": A3})
        self.assertEqual((status, out["error"]), (403, "author_mismatch"))
        self.assertEqual(self.ops.head_seq(), 0)
        status, out = self.req("POST", "/v1/project/p/append", body={"batch": [post()], "author": A1})
        self.assertEqual(status, 200)
        self.assertEqual(self.ops.entries()[-1]["author"], A1)

    def test_tenant_comes_from_the_token_only(self):
        other = self.project(self.tb["tenant"], "p")
        other.grant(A1, "write", by="op")
        body = {"batch": [post("from-b")], "tenant": self.ta["tenant"], "tenant_id": self.ta["tenant"]}
        status, out = self.req("POST", "/v1/project/p/append", body=body, toks=self.tb)
        self.assertEqual(status, 200, out)
        self.assertEqual((self.ops.head_seq(), other.head_seq()), (0, 1))
        status, state = self.req("GET", "/v1/project/p/state", query="tenant=" + self.ta["tenant"], toks=self.tb)
        self.assertEqual((status, state), (200, other.state()))
        self.assertNotEqual(state, self.ops.state())
        # a project only tenant A has is unknown to tenant B's token
        self.project(self.ta["tenant"], "only-a").grant(A1, "write", by="op")
        status, out = self.req("GET", "/v1/project/only-a/state", toks=self.tb)
        self.assertEqual((status, out["error"]), (404, "unknown_project"))
        status, listing = self.req("GET", "/v1/project", toks=self.tb)
        self.assertEqual((status, listing["projects"], listing["heads"]["p"]["head_seq"]), (200, ["p"], 1))

    def test_no_grant_is_403_and_read_grant_cannot_write(self):
        for path in ("/v1/project/p/state", "/v1/project/p/entries", "/v1/project/p/search"):
            status, out = self.req("GET", path, who=A2)
            self.assertEqual((status, out["error"]), (403, "no_grant"), path)
        self.assertEqual(self.req("GET", "/v1/project", who=A2), (200, {"projects": [], "heads": {}}))
        status, out = self.req("POST", "/v1/project/p/append", who=A3, body={"batch": [post()]})
        self.assertEqual(status, 403, out)
        self.assertEqual(self.ops.head_seq(), 0)
        self.assertEqual(self.req("GET", "/v1/project/p/state", who=A3)[0], 200)

    def test_operator_appends_are_refused(self):
        status, out = self.req("POST", "/v1/project/p/append", body={"batch": [post()], "operator": True})
        self.assertEqual((status, out["error"]), (403, "operator_only"))

    def test_keyed_replay_after_a_dropped_answer(self):
        _, first = self.req("POST", "/v1/project/p/append", body={"batch": [post()], "key": "k-1"})
        status, again = self.req("POST", "/v1/project/p/append", body={"batch": [post()], "key": "k-1"})
        self.assertEqual(status, 200)
        self.assertTrue(again.get("replayed"))
        self.assertEqual(again["ids"], first["ids"])
        self.assertEqual(self.ops.head_seq(), 1)
        status, out = self.req("POST", "/v1/project/p/append", body={"batch": [post("x")], "key": "k-1"})
        self.assertEqual((status, out["error"]), (409, "key_conflict"))

    def test_run_fence_over_the_register(self):
        def fenced(run, who=A1):
            return self.req("POST", "/v1/project/p/append", who=who, body={"batch": [post()], "run": run,
                                                                           "fenced": True})
        status, out = fenced("run-1")
        self.assertEqual((status, out["error"]), (409, "run_inactive"))
        self.assertEqual(self.req("POST", "/v1/runs/start", body={"run": "run-1", "host": "h1"})[0], 200)
        self.assertEqual(fenced("run-1")[0], 200)
        self.assertEqual(self.req("POST", "/v1/runs/renew", body={"run": "run-1"})[0], 200)
        # the lease stopped being renewed: past its 120 s, by the database's clock
        self.admin_sql("UPDATE projects.runs_live SET lease_until = now() - interval '1 second' WHERE run = 'run-1'")
        status, out = fenced("run-1")
        self.assertEqual((status, out["error"]), (409, "run_inactive"))
        status, out = self.req("POST", "/v1/runs/renew", body={"run": "run-1"})
        self.assertEqual((status, out["error"]), (409, "run_inactive"))
        # another employee's run: refused to me, not mine to end
        self.assertEqual(self.req("POST", "/v1/runs/start", who=A3, body={"run": "run-3", "host": "h3"})[0], 200)
        self.assertEqual(fenced("run-3")[1]["error"], "run_inactive")
        status, out = self.req("POST", "/v1/runs/end", body={"run": "run-3"})
        self.assertEqual((status, out["error"]), (409, "run_conflict"))
        # end is idempotent
        self.assertEqual(self.req("POST", "/v1/runs/end", who=A3, body={"run": "run-3"})[0], 200)
        self.assertEqual(self.req("POST", "/v1/runs/end", who=A3, body={"run": "run-3"})[0], 200)

    def test_relay_body_rules(self):
        tok = self.ta[A1]
        status, out, _ = jcall(self.app, "POST", "/v1/project/p/append", tok, raw=b"x" * (MAX_BYTES + 1))
        self.assertEqual((status, out["error"]), (413, "too_large"))
        status, out, _ = jcall(self.app, "POST", "/v1/project/p/append", tok, raw=b"{not json")
        self.assertEqual((status, out["error"]), (400, "bad_request"))
        status, out, _ = jcall(self.app, "POST", "/v1/project/p/append", tok, raw=b"[1]")
        self.assertEqual((status, out["error"], out["message"]), (400, "bad_request", "body is not a JSON object"))
        status, out, _ = jcall(self.app, "POST", "/v1/project/p/append", tok, raw=b"{}", ctype="text/plain")
        self.assertEqual((status, out["error"]), (415, "unsupported_media_type"))
        self.assertEqual(self.ops.head_seq(), 0)
        status, out = self.req("DELETE", "/v1/project/p/state")
        self.assertEqual((status, out["error"]), (405, "method_not_allowed"))

    def test_revoked_token_and_clock_skew(self):
        self.control.revoke_token(self.ta[A1])
        status, out, headers = jcall(self.app, "GET", "/v1/project", self.ta[A1])
        self.assertEqual(status, 401)
        from relay.storage import postgres as rpg
        skewed = App(None, clock=lambda: self.now, storage=rpg.PostgresStorage(self._pg_app_dsn),
                     wall=lambda: self.now - timedelta(days=30))
        self.addCleanup(skewed.close)
        status, out, headers = jcall(skewed, "GET", "/v1/project", self.ta[A3])
        self.assertEqual(status, 503)
        self.assertIn("clock skew", out["error"])

    def test_unmigrated_project_schema_is_503(self):
        self.admin_sql("DELETE FROM projects.schema_migrations")
        status, out = self.req("GET", "/v1/project/p/state")
        self.assertEqual((status, out["error"]), (503, "project_store_unavailable"))

    def test_engine_client_over_real_http(self):
        """The engine's RemoteProject and RunLease against this app served on a loopback port (wsgiref)."""
        class Quiet(simple_server.WSGIRequestHandler):
            def log_message(self, *args):
                pass
        httpd = simple_server.make_server("127.0.0.1", 0, self.app, handler_class=Quiet)
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 5)
        self.addCleanup(httpd.server_close)
        self.addCleanup(httpd.shutdown)
        home = tempfile.mkdtemp(prefix="p3b-home-")
        self.addCleanup(shutil.rmtree, home, True)
        tf = os.path.join(home, "relay.token")
        with open(tf, "w") as fh:
            fh.write(self.ta[A1] + "\n")
        os.chmod(tf, 0o600)
        cj = os.path.join(home, "company.json")
        with open(cj, "w") as fh:
            json.dump({"server": "http://127.0.0.1:%d" % httpd.server_address[1], "tenant": "acme",
                       "token_file": "relay.token"}, fh)
        os.chmod(cj, 0o600)
        remote, lease_mod, PE = self.E["remote"], self.E["lease"], self.E["ProjectError"]
        cfg = remote.load_config(home)
        self.assertEqual(remote.project_names(cfg), ["p"])
        rp = remote.RemoteProject(cfg, "p", me=A1)
        out = rp.append([post("over", "http")], author=A1, key="k-http")
        self.assertEqual(out["seq_to"], 1)
        self.assertEqual(rp.state(), self.ops.state())
        self.assertEqual(rp.entries(), self.ops.entries())
        self.assertEqual(rp.head_seq(), 1)
        lease = lease_mod.RunLease(home, "run-h", cfg, renew_seconds=3600).start()
        self.assertTrue(lease.active)
        self.assertEqual(rp.append([post()], author=A1, run="run-h", fence="x")["seq_to"], 2)
        lease.end()
        with self.assertRaises(PE) as cm:
            rp.append([post()], author=A1, run="run-h", fence="x")
        self.assertEqual(cm.exception.code, "run_inactive")
        with self.assertRaises(LookupError):
            remote.RemoteProject(cfg, "nope", me=A1).state()
        self.assertEqual(self.ops.head_seq(), 2)

    # ---- storage P4a (engine eb5ab794): heads on the list route, capture over a token (k3) ----------------------
    def test_p4a_heads_ride_the_list_route_for_readable_projects_only(self):
        self.assertEqual(self.req("POST", "/v1/project/p/append", body={"batch": [post()]})[0], 200)
        self.cli("project", "add", self.ta["tenant"], "hidden")  # closed until a grant (ruling D3)
        for who in (A1, A3):
            status, listing = self.req("GET", "/v1/project", who=who)
            self.assertEqual((status, listing["projects"], sorted(listing["heads"])), (200, ["p"], ["p"]), who)
            head = listing["heads"]["p"]
            self.assertEqual(sorted(head), ["head_seq", "last_at", "redact_gen"])
            self.assertEqual((head["head_seq"], head["last_at"]), (1, self.ops.last_at()))

    def test_p4a_ingest_through_the_relay_is_authored_by_the_channel_and_stamped_with_the_token(self):
        key = "capture:%s:e1" % A1
        body = {"batch": [capture(A1, src="telegram", via="david")], "ingest": True, "key": key}
        status, out = self.req("POST", "/v1/project/p/append", body=body)
        self.assertEqual(status, 200, out)
        e = self.ops.entries()[-1]
        self.assertEqual((e["author"], e["body"]["capture"]["via"]), ("ingest:telegram", A1))
        status, again = self.req("POST", "/v1/project/p/append", body=body)
        self.assertEqual((status, again.get("replayed"), self.ops.head_seq()), (200, True, 1), again)
        # judged on the token's employee, never on the human role the source claims (k3(b))
        status, out = self.req("POST", "/v1/project/p/append", body={"batch": [claim(e["id"])]})
        self.assertEqual((status, out.get("error")), (400, "not_human_source"), out)
        src = self.req("GET", "/v1/project/p/state")[1]["sources"][e["id"]]
        self.assertEqual((src["role"], src["via"], src["claimed_role"], src["ceiling"]), ("other", A1, "human",
                                                                                          "observed"))

    def test_p4a_a_plain_source_gets_the_tokens_via_over_the_clients(self):
        status, out = self.req("POST", "/v1/project/p/append", body={"batch": [capture(A1, via="david")]})
        self.assertEqual(status, 200, out)
        self.assertEqual(self.ops.entries()[-1]["body"]["capture"]["via"], A1)

    def test_p4a_ingest_refusals_through_the_relay(self):
        cases = ((A1, {"batch": [capture(A2)], "ingest": True}, 403, "ingest_home_mismatch"),
                 (A1, {"batch": [post()], "ingest": True}, 400, "bad_ingest"),
                 (A1, {"batch": [capture(A1)], "ingest": True, "key": "capture:%s:e1" % A2}, 400, "bad_ingest"),
                 (A3, {"batch": [capture(A3)], "ingest": True}, 403, "no_grant"),
                 (A2, {"batch": [capture(A2)], "ingest": True}, 403, "no_grant"))
        for who, body, code, error in cases:
            status, out = self.req("POST", "/v1/project/p/append", who=who, body=body)
            self.assertEqual((status, out.get("error")), (code, error), (who, body))
        self.assertEqual(self.ops.head_seq(), 0)

    # ---- the owner's CLI (ruling D3) ----------------------------------------------------------------------------
    def cli(self, *argv, login="owner"):
        from relay import cli as relay_cli
        tmp = tempfile.mkdtemp(prefix="p3b-cli-")
        self.addCleanup(shutil.rmtree, tmp, True)
        f = os.path.join(tmp, "conninfo")
        with open(f, "w") as fh:
            fh.write((self.owner_dsn if login == "owner" else self._pg_app_dsn) + "\n")
        os.chmod(f, 0o600)
        out = io.StringIO()
        relay_cli.main(["--pg-conninfo-file", f] + list(argv), out=out)
        return out.getvalue()

    def test_owner_cli_makes_projects_and_grants(self):
        t = self.ta["tenant"]
        self.assertRegex(self.cli("project", "migrate"), r"^project schema version \d+\n$")
        self.assertEqual(self.cli("project", "add", t, "q"), "%s\tq\tclosed until project grant\n" % t)
        self.assertEqual(self.cli("project", "add", t, "q"), "%s\tq\tclosed until project grant\n" % t)
        self.assertEqual(self.req("GET", "/v1/project", who=A2), (200, {"projects": [], "heads": {}}))
        status, out = self.req("POST", "/v1/project/q/append", who=A2, body={"batch": [post()]})
        self.assertEqual((status, out["error"]), (403, "no_grant"))
        self.assertEqual(self.cli("project", "grant", t, "q", A2, "write"), "q\t%s\twrite\n" % A2)
        self.assertEqual(self.req("POST", "/v1/project/q/append", who=A2, body={"batch": [post()]})[0], 200)
        listing = self.cli("project", "list", t)
        self.assertIn("p\thead 0\t", listing)
        self.assertIn("q\thead 1\t%s=write\n" % A2, listing)
        self.assertEqual(self.cli("project", "revoke", t, "q", A2), "q\t%s\trevoked\n" % A2)
        self.assertEqual(self.req("GET", "/v1/project/q/state", who=A2)[0], 403)
        self.assertEqual(self.cli("project", "revoke", t, "q", A2), "q\t%s\thad no grant\n" % A2)
        self.assertNotIn("q", [line.split("\t")[0] for line in self.cli("project", "list", self.tb["tenant"])
                               .splitlines()])

    def test_owner_cli_refusals(self):
        t = self.ta["tenant"]
        cases = ((("project", "add", "t_nosuchtenant00", "q"), "no such tenant"),
                 (("project", "add", t, "Bad Name"), "a project name"),
                 (("project", "add", t, "company"), "a project name"),
                 (("project", "grant", t, "nope", A2, "read"), "no project nope"))
        for argv, text in cases:
            with self.assertRaises(SystemExit) as cm:
                self.cli(*argv)
            self.assertIn(text, str(cm.exception), argv)
        with self.assertRaises(SystemExit) as cm:
            self.cli("project", "grant", t, "p", A2, "write", login="app")  # relay_app cannot grant
        self.assertTrue(str(cm.exception).startswith("project grant: "))
        self.assertEqual(self.req("GET", "/v1/project/p/state", who=A2)[0], 403)


class OwnerCliSqlite(RelayCase):
    def test_project_commands_need_postgres(self):
        from relay import cli as relay_cli
        with self.assertRaises(SystemExit) as cm:
            relay_cli.main(["--data", self.data_dir, "project", "list", "t_x"], out=io.StringIO())
        self.assertIn("needs Postgres", str(cm.exception))
