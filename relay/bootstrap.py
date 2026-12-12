"""`relay init` (corp deploy CD3, ruling e3): set up a new Postgres relay with one owner command.

The administrator gives a superuser connection string once, in an owner-only file (`--pg-conninfo-file`). `init`:
1. reserves the two output files (new, mode 0600; an existing file is never overwritten);
2. checks the cluster: nothing of the relay's there yet (go on), all of it there and at this relay's schema (a no-op
   that says so and writes nothing), or part of it (refused, naming what exists; nothing is changed);
3. runs the relay's BOOTSTRAP_SQL as written, gives relay_owner and relay_app new random passwords (hashed on this
   side, so the server never sees them in clear), and makes the projects schema owned by relay_owner;
4. writes the owner and app connection strings (the superuser's host and TLS settings, the new login and password,
   dbname relay, and connect_timeout=10 unless the superuser's string sets its own, which is kept);
5. as relay_owner: `migrate`, then `project migrate` when the engine at PROJECTS_PIN is installed.

The superuser connection string is only read: it is never written to a file, printed or put in an error message.
Neither are the new passwords, except into the two output files.
"""
from __future__ import annotations

import os
import secrets

from . import projects
from .storage import SchemaError
from .storage import postgres as rpg

DATABASE = "relay"
# The engine's BOOTSTRAP_SQL (synthetics/projectstore/postgres.py at the PROJECTS_PIN commit); a test checks they match.
PROJECTS_BOOTSTRAP_SQL = ("CREATE SCHEMA projects AUTHORIZATION relay_owner",)
# Connection settings carried from the superuser's string into the two new ones. Everything that says who connects
# (user, password, passfile, service, client certificate and key) is left out.
CARRIED = ("host", "hostaddr", "port", "sslmode", "sslrootcert", "sslcrl", "sslcrldir", "sslsni", "connect_timeout",
           "target_session_attrs", "channel_binding", "gssencmode", "keepalives", "keepalives_idle",
           "keepalives_interval", "keepalives_count", "tcp_user_timeout")


# Seconds a copy waits for the database when the superuser's string sets no connect_timeout (libpq's default is to
# wait indefinitely). A laptop's company join is built on it (engine companyjoin.RELAY_DB_CONNECT_TIMEOUT_S; a test
# checks they match at the pin).
CONNECT_TIMEOUT_S = 10


class InitError(Exception):
    """Refused or failed; the message never holds a connection string or a password."""


def _bootstrap_statements():
    """BOOTSTRAP_SQL split at its "-- then, connected to the database relay:" line: (cluster part, database part)."""
    first, second, part = [], [], None
    part = first
    for statement in rpg.BOOTSTRAP_SQL:
        if statement.startswith("--"):
            part = second
            continue
        part.append(statement)
    return tuple(first), tuple(second)


def _reserve(path):
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    except FileExistsError:
        raise InitError("%s exists; init never overwrites a connection file" % path)
    except OSError as exc:
        raise InitError("cannot create %s: %s" % (path, exc.strerror))
    return fd


def _conninfo(base, user, password, dbname):
    params = {k: v for k, v in base.items() if k in CARRIED}
    params.setdefault("connect_timeout", str(CONNECT_TIMEOUT_S))
    params.update(user=user, password=password, dbname=dbname)
    return rpg.psycopg.conninfo.make_conninfo("", **params)


def _with_db(su, dbname):
    params = dict(su)
    params["dbname"] = dbname
    return rpg.psycopg.conninfo.make_conninfo("", **params)


def _state(conn):
    """Which of the relay's cluster objects exist: {"relay_owner": bool, "relay_app": bool, "database": bool}."""
    roles = {r for (r,) in conn.execute("SELECT rolname FROM pg_roles WHERE rolname IN (%s, %s)",
                                        (rpg.OWNER_ROLE, rpg.APP_ROLE)).fetchall()}
    db = conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (DATABASE,)).fetchone() is not None
    return {rpg.OWNER_ROLE: rpg.OWNER_ROLE in roles, rpg.APP_ROLE: rpg.APP_ROLE in roles, "database": db}


def _may_bootstrap(conn):
    row = conn.execute("SELECT rolsuper, rolcreaterole, rolcreatedb FROM pg_roles WHERE rolname = current_user"
                       ).fetchone()
    return bool(row) and (row[0] or (row[1] and row[2]))


def _existing(su, engine):
    """The cluster already has the roles and the database: a no-op line when both schemas are at this relay's
    versions, else InitError naming what differs."""
    dsn = _with_db(su, DATABASE)
    try:
        store = rpg.PostgresStorage(dsn)
    except SchemaError as exc:
        raise InitError("the database %s exists but its relay schema does not match this relay (%s); upgrade it with "
                        "`migrate` and the owner file, nothing was changed" % (DATABASE, exc))
    except rpg.psycopg.errors.InvalidSchemaName:
        raise InitError("the database %s exists but has no relay schema; finish by hand as docs/operating.md says or "
                        "drop it; nothing was changed" % DATABASE)
    try:
        version = store.schema_version()
    finally:
        store.close()
    if engine is None:
        return "already set up: schema %d (project schema not checked: no engine); nothing changed" % version
    pg = engine.pg
    try:
        be = pg.PostgresProjectBackend(dsn, "t-init", "init")
    except pg.SchemaError as exc:
        raise InitError("the projects schema does not match the engine at PROJECTS_PIN (%s); run `project migrate` "
                        "with the owner file, nothing was changed" % exc)
    except pg.psycopg.errors.InvalidSchemaName:
        raise InitError("the database %s has no projects schema; make it as docs/operating.md says, then `project "
                        "migrate`; nothing was changed" % DATABASE)
    try:
        pversion = be.schema_version()
    finally:
        be.close()
    return "already set up: schema %d, project schema %d; nothing changed" % (version, pversion)


def run(superuser_conninfo, owner_out, app_out, out):
    """`relay init`. Prints what it did; raises InitError (nothing printed holds a secret)."""
    if rpg.psycopg is None:
        raise InitError("the Postgres driver psycopg is not installed (requirements-postgres.txt)")
    paths = [os.path.abspath(p) for p in (owner_out, app_out)]
    if paths[0] == paths[1]:
        raise InitError("the owner and app files must be two different files")
    psycopg = rpg.psycopg
    import psycopg.conninfo  # noqa: F401 (submodules used below)
    import psycopg.sql  # noqa: F401
    su = psycopg.conninfo.conninfo_to_dict(superuser_conninfo)
    engine, reason = projects.load_engine(superuser_conninfo)
    fds = {}
    written = False
    try:
        for p in paths:
            fds[p] = _reserve(p)
        try:
            conn = psycopg.connect(superuser_conninfo, autocommit=True)
        except psycopg.Error as exc:
            raise InitError("cannot connect with the superuser file (%s)" % type(exc).__name__)
        try:
            if not _may_bootstrap(conn):
                raise InitError("this login is not a superuser (or a role with CREATEROLE and CREATEDB)")
            state = _state(conn)
            if all(state.values()):
                conn.close()
                print(_existing(su, engine), file=out)
                return
            if any(state.values()):
                have = ", ".join(k if k != "database" else "database %s" % DATABASE for k, v in state.items() if v)
                raise InitError("partly set up already (%s exist); finish by hand as docs/operating.md says or drop "
                                "them; nothing was changed" % have)
            first, second = _bootstrap_statements()
            for statement in first:
                conn.execute(statement)
            passwords = {}
            for role in (rpg.OWNER_ROLE, rpg.APP_ROLE):
                passwords[role] = secrets.token_urlsafe(32)
                hashed = conn.pgconn.encrypt_password(passwords[role].encode("utf-8"), role.encode("utf-8"),
                                                      b"scram-sha-256")
                conn.execute(psycopg.sql.SQL("ALTER ROLE {} PASSWORD {}").format(
                    psycopg.sql.Identifier(role), psycopg.sql.Literal(hashed.decode("ascii"))))
        finally:
            conn.close()
        with psycopg.connect(_with_db(su, DATABASE), autocommit=True) as db:
            for statement in second + PROJECTS_BOOTSTRAP_SQL:
                db.execute(statement)
        owner = _conninfo(su, rpg.OWNER_ROLE, passwords[rpg.OWNER_ROLE], DATABASE)
        app = _conninfo(su, rpg.APP_ROLE, passwords[rpg.APP_ROLE], DATABASE)
        for p, text in zip(paths, (owner, app)):
            fd = fds.pop(p)
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(text + "\n")
        written = True
        print("made roles %s and %s, database %s, schemas relay and projects" % (rpg.OWNER_ROLE, rpg.APP_ROLE,
                                                                                DATABASE), file=out)
        print("wrote %s (owner: keep on this server) and %s (app: the relay copies' only credential), mode 0600"
              % tuple(paths), file=out)
        store = rpg.PostgresStorage(owner, migrating=True)
        try:
            store.migrate()  # migrate also makes this month's partition and the next PARTITIONS_AHEAD
            print("schema version %d" % store.schema_version(), file=out)
        finally:
            store.close()
        if engine is None:
            print("projects: not migrated (%s); once the engine at PROJECTS_PIN is installed, run `project migrate` "
                  "with the owner file" % reason, file=out)
        else:
            be = engine.pg.PostgresProjectBackend(owner, "t-owner", "migrate", migrating=True)
            try:
                be.migrate()
                print("project schema version %d" % be.schema_version(), file=out)
            finally:
                be.close()
        print("next: `tenant add`, `token issue` with the owner file; `serve` each copy with the app file",
              file=out)
    except InitError:
        raise
    except Exception as exc:
        where = ("after writing the two files: finish with `migrate` and `project migrate` and the owner file"
                 if written else "the cluster may be partly set up; see docs/operating.md")
        code = getattr(exc, "sqlstate", None)
        raise InitError("failed (%s%s); %s" % (type(exc).__name__, ", SQLSTATE %s" % code if code else "", where))
    finally:
        for p, fd in fds.items():
            os.close(fd)
            os.unlink(p)
