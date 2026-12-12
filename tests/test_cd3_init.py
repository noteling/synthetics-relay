"""Corp deploy CD3: `relay init` sets up a new Postgres relay in one owner command (plan r0 d1, ruling e3).

The tests run on a second private cluster with nothing of the relay's in it (tests/pgcluster.require_bare); each test
drops what init made. The superuser file is only read: it is never copied into the new files, printed or put in an
error. The new passwords are hashed on the client (the server's rolpassword is SCRAM and matches the file).
"""
import base64
import hashlib
import hmac
import io
import os
import shutil
import stat
import tempfile
import unittest
from unittest import mock

from relay import cli, projects
from relay.storage import postgres as rpg

SECRET = "Su-pw-NEVER-COPY-91x"


def _conninfo_dict(text):
    return rpg.psycopg.conninfo.conninfo_to_dict(text)


def _scram_matches(rolpassword, password):
    """True when rolpassword (SCRAM-SHA-256$iter:salt$StoredKey:ServerKey) was made from password."""
    head, keys = rolpassword.split("$", 1)[1].split("$")
    iters, salt = head.split(":")
    stored = keys.split(":")[0]
    salted = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), base64.b64decode(salt), int(iters))
    client = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
    return hashlib.sha256(client).digest() == base64.b64decode(stored)


class InitCase(unittest.TestCase):
    def setUp(self):
        from tests import pgcluster
        self.cluster = pgcluster.require_bare()
        self.dir = tempfile.mkdtemp(prefix="relay-cd3-")
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.addCleanup(self._drop)
        self.su_file = self.write_su("host=%s dbname=postgres user=%s password=%s"
                                     % (self.cluster.root, pgcluster_admin(), SECRET))
        self.owner_file = os.path.join(self.dir, "owner.conninfo")
        self.app_file = os.path.join(self.dir, "app.conninfo")

    def write_su(self, text, name="su.conninfo"):
        path = os.path.join(self.dir, name)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as fh:
            fh.write(text + "\n")
        return path

    def _drop(self):
        with self.cluster.connect("postgres") as conn:
            conn.execute("DROP DATABASE IF EXISTS relay WITH (FORCE)")
            for role in (rpg.OWNER_ROLE, rpg.APP_ROLE, "plain_user", "other_user"):
                conn.execute("DROP ROLE IF EXISTS %s" % role)

    def init(self, su=None, owner=None, app=None, data=False):
        out = io.StringIO()
        where = ["--data", self.dir] if data else ["--pg-conninfo-file", su or self.su_file]
        cli.main(where + ["init", "--owner-conninfo-out", owner or self.owner_file,
                          "--app-conninfo-out", app or self.app_file], out=out)
        return out.getvalue()

    def refused(self, **kw):
        with self.assertRaises(SystemExit) as cm:
            self.init(**kw)
        text = str(cm.exception.code)
        self.assertTrue(text.startswith("init: "), text)
        self.assertNotIn(SECRET, text)
        return text

    def state(self):
        with self.cluster.connect("postgres") as conn:
            roles = sorted(r for (r,) in conn.execute(
                "SELECT rolname FROM pg_roles WHERE rolname IN ('relay_owner', 'relay_app')").fetchall())
            db = conn.execute("SELECT 1 FROM pg_database WHERE datname = 'relay'").fetchone() is not None
        return roles, db

    def rolpassword(self, role):
        with self.cluster.connect("postgres") as conn:
            return conn.execute("SELECT rolpassword FROM pg_authid WHERE rolname = %s", (role,)).fetchone()[0]

    def read(self, path):
        with open(path) as fh:
            return fh.read().strip()

    def assert_untouched(self):
        self.assertEqual(self.state(), ([], False))
        self.assertFalse(os.path.exists(self.owner_file))
        self.assertFalse(os.path.exists(self.app_file))


def pgcluster_admin():
    from tests import pgcluster
    return pgcluster.ADMIN


def _no_engine():
    return mock.patch.object(projects, "load_engine", return_value=(None, "no engine in this test"))


class InitFresh(InitCase):
    def test_fresh_cluster_is_set_up(self):
        with _no_engine():
            text = self.init()
        self.assertEqual(self.state(), (["relay_app", "relay_owner"], True))
        latest = rpg.MIGRATIONS[-1][0]
        self.assertIn("schema version %d" % latest, text)
        self.assertIn("projects: not migrated (no engine in this test)", text)
        owner = rpg.PostgresStorage(self.read(self.owner_file))
        try:
            self.assertEqual(owner.schema_version(), latest)
            self.assertTrue(owner.is_owner)
        finally:
            owner.close()
        app = rpg.PostgresStorage(self.read(self.app_file))
        try:
            self.assertFalse(app.is_owner)
        finally:
            app.close()

    def test_files_are_new_0600_with_the_new_logins(self):
        old = os.umask(0o022)
        try:
            with _no_engine():
                self.init()
        finally:
            os.umask(old)
        for path, role in ((self.owner_file, rpg.OWNER_ROLE), (self.app_file, rpg.APP_ROLE)):
            st = os.lstat(path)
            self.assertTrue(stat.S_ISREG(st.st_mode))
            self.assertEqual(stat.S_IMODE(st.st_mode), 0o600)
            d = _conninfo_dict(self.read(path))
            self.assertEqual((d["user"], d["dbname"], d["host"]), (role, "relay", self.cluster.root))
            self.assertTrue(_scram_matches(self.rolpassword(role), d["password"]))
        self.assertNotEqual(_conninfo_dict(self.read(self.owner_file))["password"],
                            _conninfo_dict(self.read(self.app_file))["password"])

    def test_the_superuser_secret_goes_nowhere(self):
        before = self.read(self.su_file)
        with _no_engine():
            text = self.init()
        self.assertNotIn(SECRET, text)
        self.assertNotIn(pgcluster_admin(), text)
        for path in (self.owner_file, self.app_file):
            body = self.read(path)
            self.assertNotIn(SECRET, body)
            self.assertNotIn(pgcluster_admin(), body)
            self.assertNotIn(_conninfo_dict(body)["password"], text)
        self.assertEqual(sorted(os.listdir(self.dir)), ["app.conninfo", "owner.conninfo", "su.conninfo"])
        self.assertEqual(self.read(self.su_file), before)

    def test_carries_tls_settings_not_identity(self):
        su = self.write_su("host=%s dbname=postgres user=%s password=%s sslmode=disable connect_timeout=7 "
                           "application_name=su-tool" % (self.cluster.root, pgcluster_admin(), SECRET), "su2")
        with _no_engine():
            self.init(su=su)
        for path in (self.owner_file, self.app_file):
            d = _conninfo_dict(self.read(path))
            self.assertEqual((d.get("sslmode"), d.get("connect_timeout")), ("disable", "7"))
            self.assertNotIn("application_name", d)

    # CD5 (Codex g5, 12-12): with no connect_timeout from IT, both files get 10, the number a laptop's company join
    # is built on; one IT gave is kept (above: 7).
    def test_connect_timeout_10_when_the_superuser_string_has_none(self):
        self.assertNotIn("connect_timeout", _conninfo_dict(self.read(self.su_file)))
        with _no_engine():
            self.init()
        for path in (self.owner_file, self.app_file):
            self.assertEqual(_conninfo_dict(self.read(path)).get("connect_timeout"), "10")
        self.assertNotIn("connect_timeout", _conninfo_dict(self.read(self.su_file)))

    def test_passwords_are_hashed_on_this_side(self):
        # The session's own default is md5: a password sent in clear would be stored as md5, so SCRAM here means the
        # hash was made on this side.
        su = self.write_su("host=%s dbname=postgres user=%s options='-c password_encryption=md5'"
                           % (self.cluster.root, pgcluster_admin()), "su-md5")
        with _no_engine():
            self.init(su=su)
        for role in (rpg.OWNER_ROLE, rpg.APP_ROLE):
            self.assertTrue(self.rolpassword(role).startswith("SCRAM-SHA-256$"))

    def test_bootstrap_sql_as_written(self):
        with _no_engine():
            self.init()
        with self.cluster.connect("postgres") as conn:
            conn.execute("CREATE ROLE other_user LOGIN")
            self.assertFalse(conn.execute("SELECT has_database_privilege('other_user', 'relay', 'CONNECT')"
                                          ).fetchone()[0])
            for role in (rpg.OWNER_ROLE, rpg.APP_ROLE):
                self.assertTrue(conn.execute("SELECT has_database_privilege(%s, 'relay', 'CONNECT')", (role,)
                                             ).fetchone()[0])
        with self.cluster.connect("relay") as conn:
            owners = dict(conn.execute("SELECT nspname, pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname IN "
                                       "('relay', 'projects')").fetchall())
        self.assertEqual(owners, {"relay": "relay_owner", "projects": "relay_owner"})

    def test_partitions_made(self):
        with _no_engine():
            self.init()
        with self.cluster.connect("relay") as conn:
            n = conn.execute("SELECT count(*) FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhparent "
                             "WHERE c.relname = 'messages'").fetchone()[0]
        self.assertGreaterEqual(n, rpg.PARTITIONS_AHEAD + 1)


class InitRefuses(InitCase):
    def test_never_overwrites_an_owner_file(self):
        with open(self.owner_file, "w") as fh:
            fh.write("keep me\n")
        text = self.refused()
        self.assertIn("exists; init never overwrites", text)
        self.assertEqual(self.read(self.owner_file), "keep me")
        self.assertFalse(os.path.exists(self.app_file))
        self.assertEqual(self.state(), ([], False))

    def test_never_overwrites_an_app_file(self):
        with open(self.app_file, "w") as fh:
            fh.write("keep me\n")
        self.refused()
        self.assertEqual(self.read(self.app_file), "keep me")
        self.assertFalse(os.path.exists(self.owner_file))
        self.assertEqual(self.state(), ([], False))

    def test_never_follows_a_symlink(self):
        target = os.path.join(self.dir, "target")
        os.symlink(target, self.owner_file)
        self.refused()
        self.assertFalse(os.path.exists(target))
        self.assertEqual(self.state(), ([], False))

    def test_one_file_for_both_refused(self):
        text = self.refused(app=self.owner_file)
        self.assertIn("two different files", text)
        self.assert_untouched()

    def test_sqlite_refused(self):
        text = self.refused(data=True)
        self.assertIn("needs Postgres", text)
        self.assert_untouched()

    def test_superuser_file_must_be_0600(self):
        os.chmod(self.su_file, 0o640)
        self.assertIn("0600", self.refused())
        self.assert_untouched()

    def test_not_a_superuser(self):
        with self.cluster.connect("postgres") as conn:
            conn.execute("CREATE ROLE plain_user LOGIN")
        su = self.write_su("host=%s dbname=postgres user=plain_user" % self.cluster.root, "plain")
        self.assertIn("not a superuser", self.refused(su=su))
        self.assert_untouched()

    def test_partly_set_up_refused(self):
        with self.cluster.connect("postgres") as conn:
            conn.execute("CREATE ROLE relay_owner LOGIN")
        text = self.refused()
        self.assertIn("partly set up already (relay_owner exist)", text)
        self.assertEqual(self.state(), (["relay_owner"], False))
        self.assertFalse(os.path.exists(self.owner_file))
        self.assertFalse(os.path.exists(self.app_file))

    def test_database_without_relay_schema_refused(self):
        with self.cluster.connect("postgres") as conn:
            for statement in rpg.BOOTSTRAP_SQL[:3]:
                conn.execute(statement)
        text = self.refused()
        self.assertIn("exists but has no relay schema", text)
        self.assertIn("nothing was changed", text)
        self.assertFalse(os.path.exists(self.owner_file))
        self.assertFalse(os.path.exists(self.app_file))

    def test_unmigrated_database_refused(self):
        with self.cluster.connect("postgres") as conn:
            for statement in rpg.BOOTSTRAP_SQL[:3]:
                conn.execute(statement)
        with self.cluster.connect("relay") as conn:
            for statement in rpg.BOOTSTRAP_SQL[4:]:
                conn.execute(statement)
        text = self.refused()
        self.assertIn("relay schema does not match", text)
        self.assertIn("nothing was changed", text)
        self.assertFalse(os.path.exists(self.owner_file))
        self.assertEqual(self.state(), (["relay_app", "relay_owner"], True))

    def test_cannot_connect(self):
        su = self.write_su("host=%s/nowhere dbname=postgres user=%s password=%s" % (self.cluster.root,
                                                                                    pgcluster_admin(), SECRET), "bad")
        text = self.refused(su=su)
        self.assertIn("cannot connect with the superuser file (", text)
        self.assert_untouched()

    def test_failure_before_the_files_removes_them(self):
        with _no_engine(), mock.patch.object(rpg, "BOOTSTRAP_SQL", ("CREATE ROLE relay_owner LOGIN", "SELEC broken")):
            text = self.refused()
        self.assertIn("failed (SyntaxError, SQLSTATE 42601); the cluster may be partly set up", text)
        self.assertFalse(os.path.exists(self.owner_file))
        self.assertFalse(os.path.exists(self.app_file))

    def test_failure_after_the_files_keeps_them(self):
        with _no_engine(), mock.patch.object(rpg.PostgresStorage, "migrate", side_effect=RuntimeError("boom")):
            text = self.refused()
        self.assertIn("after writing the two files: finish with `migrate`", text)
        self.assertNotIn("boom", text)
        out = io.StringIO()
        cli.main(["--pg-conninfo-file", self.owner_file, "migrate"], out=out)
        self.assertIn("schema version %d" % rpg.MIGRATIONS[-1][0], out.getvalue())


class InitAgain(InitCase):
    def test_second_run_is_a_no_op(self):
        with _no_engine():
            self.init()
            pw = {r: self.rolpassword(r) for r in (rpg.OWNER_ROLE, rpg.APP_ROLE)}
            owner2, app2 = os.path.join(self.dir, "o2"), os.path.join(self.dir, "a2")
            text = self.init(owner=owner2, app=app2)
        self.assertEqual(text.strip(), "already set up: schema %d (project schema not checked: no engine); nothing "
                         "changed" % rpg.MIGRATIONS[-1][0])
        self.assertFalse(os.path.exists(owner2))
        self.assertFalse(os.path.exists(app2))
        self.assertEqual({r: self.rolpassword(r) for r in pw}, pw)


class InitWithEngine(InitCase):
    """The engine at PROJECTS_PIN (SYNTHETIC_SRC): init also runs `project migrate`; /v1/health is 200 after it."""

    def setUp(self):
        from tests.test_p3b_projects import engine
        self.E = engine()
        if self.E is None:
            self.skipTest("set SYNTHETIC_SRC to a noteling/synthetic checkout at the PROJECTS_PIN commit")
        InitCase.setUp(self)

    def test_projects_bootstrap_is_the_engines(self):
        from relay import bootstrap
        self.assertEqual(tuple(bootstrap.PROJECTS_BOOTSTRAP_SQL), tuple(self.E["pg"].BOOTSTRAP_SQL))

    def test_project_schema_migrated(self):
        text = self.init()
        latest = self.E["pg"].MIGRATIONS[-1][0]
        self.assertIn("project schema version %d" % latest, text)
        be = self.E["pg"].PostgresProjectBackend(self.read(self.owner_file), "t-x", "x")
        try:
            self.assertEqual(be.schema_version(), latest)
        finally:
            be.close()

    def test_health_is_ok_after_init(self):
        from relay import app as relay_app
        from tests.helpers import call
        self.init()
        storage = rpg.PostgresStorage(self.read(self.app_file))
        app = relay_app.make_app(None, storage=storage)
        self.addCleanup(app.close)
        res = call(app, "GET", "/v1/health")
        self.assertEqual(res.status, "200 OK", res.body)
        body = res.json()
        self.assertEqual((body["ok"], body["projects"], body["project_schema"]),
                         (True, "on", self.E["pg"].MIGRATIONS[-1][0]))

    def test_second_run_checks_the_project_schema(self):
        self.init()
        text = self.init(owner=os.path.join(self.dir, "o2"), app=os.path.join(self.dir, "a2"))
        self.assertEqual(text.strip(), "already set up: schema %d, project schema %d; nothing changed"
                         % (rpg.MIGRATIONS[-1][0], self.E["pg"].MIGRATIONS[-1][0]))

    def test_second_run_with_no_projects_schema_refused(self):
        self.init()
        with self.cluster.connect("relay") as conn:
            conn.execute("DROP SCHEMA projects CASCADE")
        text = self.refused(owner=os.path.join(self.dir, "o2"), app=os.path.join(self.dir, "a2"))
        self.assertIn("has no projects schema", text)


if __name__ == "__main__":
    unittest.main()
