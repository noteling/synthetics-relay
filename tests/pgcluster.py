"""A throwaway private Postgres cluster for the Postgres tests (P0 r1 §7).

RELAY_TEST_PG_BIN names a directory with initdb, pg_ctl and postgres (for example Postgres.app's
/Applications/Postgres.app/Contents/Versions/18/bin). The first test that needs it starts one cluster for the whole
test process: created with initdb in a new 0700 directory /tmp/<prefix>XXXX, owned by the user running the tests,
listening on a unix socket in that directory only (listen_addresses=''), trust auth on that socket. It is stopped and
removed when the process exits. It never connects to any other Postgres on the machine.

The prefix is RELAY_TEST_PG_PREFIX (1-6 lowercase letters; default "rpg"), so a gate's clusters can be told from
another person's. Before initdb the directory gets owner.json ({pid, started, created}: this process's pid, its start
time as `ps -o lstart=` prints it, and the UTC time), the same file the engine's tests/pgcluster.py writes (storage
P5c, ruling b1). A test process that is killed never runs its exit hook; `python -m tests.pgreap --prefix rpg` from a
noteling/synthetic checkout uses the file to stop and remove such a cluster once its owner is gone, never by its name
alone.

Without RELAY_TEST_PG_BIN, or without psycopg, the Postgres tests skip, and say so once on stderr.
"""
import atexit
import itertools
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timezone

from relay.storage import postgres as pg_backend

ADMIN = "relay_admin"
TMP = "/tmp"  # short: a unix socket path is limited to ~100 bytes
PREFIX_ENV = "RELAY_TEST_PG_PREFIX"
DEFAULT_PREFIX = "rpg"
OWNER_FILE = "owner.json"
_PREFIX_RE = re.compile(r"^[a-z]{1,6}$")
_cluster = None
_bare = None
_warned = []
_numbers = itertools.count(1)


def prefix():
    """The cluster directory prefix: $RELAY_TEST_PG_PREFIX, else "rpg". 1-6 lowercase letters, or RuntimeError."""
    value = os.environ.get(PREFIX_ENV, DEFAULT_PREFIX)
    if not _PREFIX_RE.match(value):
        raise RuntimeError("%s must be 1-6 lowercase letters (a-z), not %r" % (PREFIX_ENV, value))
    return value


def _process_start(pid):
    res = subprocess.run(["ps", "-o", "lstart=", "-p", str(int(pid))], stdin=subprocess.DEVNULL,
                         stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, universal_newlines=True)
    out = " ".join(res.stdout.split())
    return out if res.returncode == 0 and out else None


def write_owner(root):
    """Write <root>/owner.json (0600, never over an existing file) naming this process as the cluster's owner."""
    pid = os.getpid()
    rec = {"pid": pid, "started": _process_start(pid),
           "created": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
    fd = os.open(os.path.join(root, OWNER_FILE), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        json.dump(rec, fh)
    return rec


def skip_reason():
    if not os.environ.get("RELAY_TEST_PG_BIN"):
        return "RELAY_TEST_PG_BIN is not set"
    if pg_backend.psycopg is None:
        return "psycopg is not installed (requirements-postgres.txt)"
    return None


def require():
    """Skip the calling test class unless a private cluster can run."""
    reason = skip_reason()
    if reason:
        if not _warned:
            _warned.append(1)
            sys.stderr.write("\n*** POSTGRES TESTS SKIPPED: %s ***\n" % reason)
        raise unittest.SkipTest("Postgres tests: " + reason)
    return cluster()


class Cluster(object):
    def __init__(self, bindir, roles=True):
        self.bindir = bindir
        self.root = tempfile.mkdtemp(prefix=prefix(), dir=TMP)
        os.chmod(self.root, 0o700)
        write_owner(self.root)  # before initdb: a cluster whose process dies can be reaped (engine tests/pgreap.py)
        self.data = os.path.join(self.root, "data")
        self.log = os.path.join(self.root, "server.log")
        self.started = False
        atexit.register(self.stop)
        self._run("initdb", "-D", self.data, "-U", ADMIN, "-A", "trust", "-E", "UTF8", "--no-locale",
                  "--no-instructions")
        opts = ("-c listen_addresses='' -c unix_socket_directories='%s' -c unix_socket_permissions=0700 "
                "-c fsync=off -c synchronous_commit=off -c full_page_writes=off -c max_connections=200" % self.root)
        self._run("pg_ctl", "-D", self.data, "-l", self.log, "-w", "-o", opts, "start")
        self.started = True
        if not roles:  # a bare cluster (corp deploy CD3, `relay init`): nothing of the relay's in it yet
            return
        with self.connect("postgres") as conn:
            for role in (pg_backend.OWNER_ROLE, pg_backend.APP_ROLE):
                conn.execute("CREATE ROLE %s LOGIN" % role)

    def _run(self, tool, *args):
        res = subprocess.run([os.path.join(self.bindir, tool)] + list(args), stdin=subprocess.DEVNULL,
                             stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        if res.returncode != 0:
            raise RuntimeError("%s failed (%d): %s" % (tool, res.returncode, res.stdout.decode("utf-8", "replace")))

    def dsn(self, dbname, user=ADMIN):
        return "host=%s dbname=%s user=%s" % (self.root, dbname, user)

    def connect(self, dbname, user=ADMIN):
        return pg_backend.psycopg.connect(self.dsn(dbname, user), autocommit=True)

    def new_database(self):
        """A fresh database bootstrapped as BOOTSTRAP_SQL says (schema relay owned by relay_owner), not migrated.
        Returns its name."""
        name = "relay_%d" % next(_numbers)
        with self.connect("postgres") as conn:
            conn.execute("CREATE DATABASE %s" % name)
        with self.connect(name) as conn:
            conn.execute("REVOKE ALL ON DATABASE %s FROM PUBLIC" % name)
            conn.execute("GRANT CONNECT ON DATABASE %s TO %s, %s" % (name, pg_backend.OWNER_ROLE,
                                                                     pg_backend.APP_ROLE))
            conn.execute("CREATE SCHEMA relay AUTHORIZATION %s" % pg_backend.OWNER_ROLE)
        return name

    def drop_database(self, name):
        with self.connect("postgres") as conn:
            conn.execute("DROP DATABASE IF EXISTS %s WITH (FORCE)" % name)

    def stop(self):
        if self.started:
            self.started = False
            subprocess.run([os.path.join(self.bindir, "pg_ctl"), "-D", self.data, "-m", "immediate", "-w", "stop"],
                           stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        shutil.rmtree(self.root, True)


def cluster():
    global _cluster
    if _cluster is None:
        _cluster = Cluster(os.environ["RELAY_TEST_PG_BIN"])
    return _cluster


class PgDatabase(unittest.TestCase):
    """A fresh bootstrapped database per test; owner() and app() open storages on it as the two roles."""

    migrate = True

    def setUp(self):
        self.cluster = require()
        self.db = self.cluster.new_database()
        self.addCleanup(self.cluster.drop_database, self.db)
        if self.migrate:
            owner = pg_backend.PostgresStorage(self.owner_dsn, migrating=True)
            try:
                owner.migrate()
            finally:
                owner.close()

    @property
    def owner_dsn(self):
        return self.cluster.dsn(self.db, pg_backend.OWNER_ROLE)

    @property
    def app_dsn(self):
        return self.cluster.dsn(self.db, pg_backend.APP_ROLE)

    def owner(self, **kw):
        storage = pg_backend.PostgresStorage(self.owner_dsn, **kw)
        self.addCleanup(storage.close)
        return storage

    def app(self, **kw):
        storage = pg_backend.PostgresStorage(self.app_dsn, **kw)
        self.addCleanup(storage.close)
        return storage

    def admin(self):
        conn = self.cluster.connect(self.db)
        self.addCleanup(conn.close)
        return conn


def require_bare():
    """Like require(), but a second cluster of this process without relay_owner and relay_app (corp deploy CD3: the
    test makes them with `relay init` and drops them again)."""
    global _bare
    require()
    if _bare is None:
        _bare = Cluster(os.environ["RELAY_TEST_PG_BIN"], roles=False)
    return _bare
