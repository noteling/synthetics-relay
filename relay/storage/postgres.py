"""Postgres backend (P0 r1 S2): the reference backend for several relay copies on one database.

Behaviour is the single-box backend's (relay/storage/sqlite.py) method for method: S2 adds the database, not new
rules. S3 changes pickup (leases), ack (body kept), expiry and retention on both backends.

Database layout (P0 r1 §2). Everything lives in the schema `relay` of a database of its own, never a company
business database. Two roles (BOOTSTRAP_SQL, run once by the database administrator):
- relay_owner (LOGIN, kept on the server): owns the schema and the tables. Runs `migrate`, ensure_partitions, the
  operator work (tenants, tokens, routes, delete) and the purge part of sweep.
- relay_app (LOGIN, the only credential relay copies hold): SELECT, INSERT, UPDATE on the mail tables, SELECT on
  tenants, tokens and routes, UPDATE of tokens.last_used_at. It has no DELETE anywhere, so a stolen app login cannot
  erase history (Q9); its sweep expires mail but leaves the purge to the owner.
Every tenant table has Row Level Security: a row is visible and writable only while the transaction's
`relay.tenant` setting names its tenant (set with set_config(..., true) at the start of every transaction). The
owner bypasses it as the table owner; relay_app is not the owner, so it applies. Every query also filters on
tenant_id, as on SQLite.

`messages` is partitioned by month on created_at (Q8), with a DEFAULT partition for rows outside the months that
exist. ensure_partitions(now) creates this month and the next three; a month that already has rows in the DEFAULT
partition is created by moving those rows into it. message_ids (not partitioned) holds the (tenant, id) key, so a
message id stays unique per tenant across all months.

The relay never auto-migrates Postgres: opening refuses a database whose migrations are behind, newer or changed,
and only the owner runs migrate.
"""
from __future__ import annotations

import hashlib
import json
import secrets
import threading
from datetime import datetime, timezone

from .. import core, tenancy
from ..core import Reject, canonical, correlate, valid_ack, validate_envelope
from ..tenancy import EMPLOYEE_RE, HOST_RE, TENANT_ID_RE, TOKEN_KINDS, format_ts, token_sha
from .base import SchemaError, Storage, TenantView
from .sqlite import migration_sha

try:
    import psycopg
except ImportError:  # the SQLite path stays stdlib only; requirements-postgres.txt installs the driver
    psycopg = None

SCHEMA = "relay"
OWNER_ROLE = "relay_owner"
APP_ROLE = "relay_app"
BODY_ENCODING = "utf8-v1"
PARTITIONS_AHEAD = 3
# pg_advisory_xact_lock key for migrate and ensure_partitions: copies and operators doing either at once take turns.
LOCK_KEY = 0x72656C6179  # "relay"

# Run once per database by its administrator (a superuser or a role with CREATEROLE and CREATEDB). Passwords are set
# by the administrator out of band (ALTER ROLE ... PASSWORD), never in this file or a relay copy's environment.
BOOTSTRAP_SQL = (
    "CREATE ROLE relay_owner LOGIN",
    "CREATE ROLE relay_app LOGIN",
    "CREATE DATABASE relay",
    "-- then, connected to the database relay:",
    "REVOKE ALL ON DATABASE relay FROM PUBLIC",
    "GRANT CONNECT ON DATABASE relay TO relay_owner, relay_app",
    "CREATE SCHEMA relay AUTHORIZATION relay_owner",
)

# Tenant tables with Row Level Security and the app's rights on them.
RLS_TABLES = ("routes", "message_ids", "messages", "questions", "counters")
# delete_tenant removes these rows, children first, before the tokens and the tenant.
TENANT_TABLES = ("questions", "messages", "message_ids", "routes", "counters")


def _policy(table):
    return ("CREATE POLICY tenant_only ON %s USING (tenant_id = current_setting('relay.tenant', true)) "
            "WITH CHECK (tenant_id = current_setting('relay.tenant', true))" % table)


MIGRATIONS = (
    (1, "tenants, tokens, routes, messages by month, questions, counters; RLS; relay_app rights", (
        "CREATE TABLE tenants (id text PRIMARY KEY, name text NOT NULL, created_at timestamptz NOT NULL, "
        "disabled_at timestamptz)",
        "CREATE TABLE tokens (id text PRIMARY KEY, tenant_id text NOT NULL REFERENCES tenants(id), kind text NOT NULL, "
        "source_label text NOT NULL, host text NOT NULL, sha256 text NOT NULL UNIQUE, created_at timestamptz NOT NULL, "
        "revoked_at timestamptz, last_used_at timestamptz)",
        "CREATE TABLE routes (tenant_id text NOT NULL REFERENCES tenants(id), sender text NOT NULL, "
        "recipient text NOT NULL, created_at timestamptz NOT NULL, PRIMARY KEY (tenant_id, sender, recipient))",
        "CREATE TABLE message_ids (tenant_id text NOT NULL REFERENCES tenants(id), id text NOT NULL, "
        "sender text NOT NULL, payload_sha256 text NOT NULL, created_at timestamptz NOT NULL, "
        "PRIMARY KEY (tenant_id, id))",
        "CREATE TABLE messages (tenant_id text NOT NULL REFERENCES tenants(id), "
        "seq bigint GENERATED ALWAYS AS IDENTITY, id text NOT NULL, sender text NOT NULL, recipient text NOT NULL, "
        "kind text NOT NULL, payload_sha256 text NOT NULL, meta text NOT NULL, body bytea, "
        "body_encoding text NOT NULL DEFAULT 'utf8-v1', answers text, correlated smallint, answers_envelope text, "
        "state text NOT NULL CHECK (state IN ('stored', 'fetched', 'acked', 'rejected', 'expired')), "
        "created_at timestamptz NOT NULL, fetched_at timestamptz, done_at timestamptz, event_id text, error text, "
        "late_reply smallint NOT NULL DEFAULT 0, PRIMARY KEY (tenant_id, created_at, id)) "
        "PARTITION BY RANGE (created_at)",
        "CREATE TABLE messages_default PARTITION OF messages DEFAULT",
        "CREATE INDEX messages_inbox ON messages (tenant_id, recipient, state, seq)",
        "CREATE INDEX messages_id ON messages (tenant_id, id)",
        "CREATE INDEX messages_state ON messages (tenant_id, state, created_at)",
        "CREATE INDEX messages_done ON messages (tenant_id, done_at)",
        "CREATE TABLE questions (tenant_id text NOT NULL REFERENCES tenants(id), envelope_id text NOT NULL, "
        "asker text NOT NULL, recipient text NOT NULL, question_id text NOT NULL, state text NOT NULL, "
        "created_at timestamptz NOT NULL, PRIMARY KEY (tenant_id, envelope_id))",
        "CREATE TABLE counters (tenant_id text NOT NULL REFERENCES tenants(id), employee text NOT NULL, "
        "name text NOT NULL, n bigint NOT NULL, PRIMARY KEY (tenant_id, employee, name))",
    ) + tuple("ALTER TABLE %s ENABLE ROW LEVEL SECURITY" % t for t in RLS_TABLES)
      + tuple(_policy(t) for t in RLS_TABLES) + (
        "GRANT USAGE ON SCHEMA relay TO relay_app",
        "GRANT SELECT ON tenants, tokens, routes TO relay_app",
        "GRANT UPDATE (last_used_at) ON tokens TO relay_app",
        "GRANT SELECT, INSERT, UPDATE ON message_ids, messages, questions, counters TO relay_app",
    )),
)


def _require_driver():
    if psycopg is None:
        raise RuntimeError("the Postgres backend needs psycopg 3: pip install --require-hashes -r "
                           "requirements-postgres.txt")


def _ts(value):
    return None if value is None else format_ts(value)


def month_start(dt):
    dt = dt.astimezone(timezone.utc)
    return datetime(dt.year, dt.month, 1, tzinfo=timezone.utc)


def next_month(dt):
    return datetime(dt.year + (dt.month == 12), dt.month % 12 + 1, 1, tzinfo=timezone.utc)


def partition_name(start):
    return "messages_%04d_%02d" % (start.year, start.month)


class PostgresStorage(Storage):
    """One relay database on Postgres. Thread-safe: every thread uses its own connection.

    conninfo: a libpq connection string (host, dbname, user; the password, if any, from the environment's
    PGPASSFILE or the string). migrating=True opens a database whose migrations are behind (for `migrate`); a newer
    or changed migration is refused either way."""

    backend = "postgres"
    migrations = MIGRATIONS

    def __init__(self, conninfo, migrating=False):
        _require_driver()
        self.conninfo = conninfo
        self._local = threading.local()
        try:
            self._prepare(migrating)
        except BaseException:
            self.close()     # a refused database leaves no connection open
            raise

    def __repr__(self):  # never the connection string: it may hold a password
        return "<PostgresStorage>"

    def _prepare(self, migrating):
        applied = self._applied()
        self._check(applied)
        missing = [v for v, _n, _s in self.migrations if v not in applied]
        if missing and not migrating:
            raise SchemaError("database is at schema version %d, this relay needs %d; the owner runs `relay migrate`"
                              % (max(applied) if applied else 0, self.migrations[-1][0]))

    @property
    def conn(self):
        conn = getattr(self._local, "conn", None)
        if conn is None or conn.closed:
            conn = psycopg.connect(self.conninfo, autocommit=True)
            # pg_temp last: a temporary table can never shadow a relay table.
            conn.execute("SELECT set_config('search_path', 'relay, pg_temp', false)")
            self._local.conn = conn
        return conn

    def close(self):
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            conn.close()
            self._local.conn = None

    @property
    def is_owner(self):
        """True when this login owns the relay schema (the owner role); relay_app is not. Asked once per storage."""
        owner = getattr(self, "_owner", None)
        if owner is None:
            row = self.conn.execute("SELECT pg_get_userbyid(nspowner) = current_user FROM pg_namespace "
                                    "WHERE nspname = %s", (SCHEMA,)).fetchone()
            owner = self._owner = bool(row and row[0])
        return owner

    # ---- migrations -----------------------------------------------------------------------------
    def _applied(self):
        conn = self.conn
        # Before migration 1 grants it, relay_app has no USAGE on the schema and cannot even look: not migrated.
        if not conn.execute("SELECT has_schema_privilege(%s, 'USAGE')", (SCHEMA,)).fetchone()[0]:
            return {}
        if conn.execute("SELECT to_regclass('relay.schema_migrations')").fetchone()[0] is None:
            return {}
        return {r[0]: r[1] for r in conn.execute("SELECT version, sha256 FROM schema_migrations")}

    def _check(self, applied):
        known = {v: migration_sha(stmts) for v, _name, stmts in self.migrations}
        for version, sha in sorted(applied.items()):
            if version not in known:
                raise SchemaError("database has migration %d, which this relay does not know; use a newer relay"
                                  % version)
            if known[version] != sha:
                raise SchemaError("migration %d in the database differs from this relay's" % version)

    def migrate(self, target=None, now=None):
        """Apply the missing migrations up to target, each in its own transaction under an advisory lock, then
        ensure the month partitions. Owner only."""
        if not self.is_owner:
            raise SchemaError("only the owner role (%s) runs migrate" % OWNER_ROLE)
        conn = self.conn
        done = []
        with conn.transaction():
            conn.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_KEY,))
            conn.execute("CREATE TABLE IF NOT EXISTS schema_migrations (version int PRIMARY KEY, name text NOT NULL, "
                         "sha256 text NOT NULL, applied_at timestamptz NOT NULL)")
            conn.execute("GRANT SELECT ON schema_migrations TO relay_app")  # copies check the version on open
        for version, name, statements in self.migrations:
            if target is not None and version > target:
                break
            with conn.transaction():
                conn.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_KEY,))
                applied = self._applied()  # under the lock: two owners migrating at once apply it once
                self._check(applied)
                if version in applied:
                    continue
                for statement in statements:
                    conn.execute(statement)
                conn.execute("INSERT INTO schema_migrations (version, name, sha256, applied_at) "
                             "VALUES (%s, %s, %s, %s)", (version, name, migration_sha(statements), tenancy._now()))
                done.append(version)
        if 1 in self._applied():
            self.ensure_partitions(now or tenancy._now())
        return done

    def schema_version(self):
        applied = self._applied()
        return max(applied) if applied else 0

    # ---- partitions -----------------------------------------------------------------------------
    def partitions(self):
        """Month partitions of messages, oldest first, as their table names (the DEFAULT one not included)."""
        return [r[0] for r in self.conn.execute(
            "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid "
            "WHERE i.inhparent = 'relay.messages'::regclass AND c.relname <> 'messages_default' ORDER BY c.relname")]

    def ensure_partitions(self, now):
        """Create the month partitions for now's month and the next PARTITIONS_AHEAD months; return the ones created.
        Rows the DEFAULT partition already holds for such a month are moved into it. Owner only."""
        if not self.is_owner:
            raise SchemaError("only the owner role (%s) creates partitions" % OWNER_ROLE)
        created = []
        start = month_start(now)
        for _ in range(PARTITIONS_AHEAD + 1):
            end = next_month(start)
            name = partition_name(start)
            conn = self.conn
            with conn.transaction():
                conn.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_KEY,))
                if conn.execute("SELECT to_regclass(%s)", ("relay." + name,)).fetchone()[0] is None:
                    self._create_partition(conn, name, start, end)
                    created.append(name)
            start = end
        return created

    def _create_partition(self, conn, name, start, end):
        bounds = (start, end)
        stray = conn.execute("SELECT count(*) FROM messages_default WHERE created_at >= %s AND created_at < %s",
                             bounds).fetchone()[0]
        if not stray:
            conn.execute("CREATE TABLE %s PARTITION OF messages FOR VALUES FROM ('%s') TO ('%s')"
                         % (name, start.isoformat(), end.isoformat()))
            return
        # Postgres refuses a new partition while the DEFAULT one holds rows in its range: build the month as a
        # plain table with those rows (seq values kept), take them out of DEFAULT, then attach it.
        conn.execute("LOCK TABLE messages_default IN ACCESS EXCLUSIVE MODE")
        conn.execute("CREATE TABLE %s (LIKE messages INCLUDING DEFAULTS INCLUDING CONSTRAINTS)" % name)
        conn.execute("INSERT INTO %s SELECT * FROM messages_default WHERE created_at >= %%s AND created_at < %%s"
                     % name, bounds)
        conn.execute("DELETE FROM messages_default WHERE created_at >= %s AND created_at < %s", bounds)
        conn.execute("ALTER TABLE messages ATTACH PARTITION %s FOR VALUES FROM ('%s') TO ('%s')"
                     % (name, start.isoformat(), end.isoformat()))

    # ---- tenants and tokens -----------------------------------------------------------------------
    def add_tenant(self, name):
        tenant_id = "t_" + secrets.token_hex(8)
        self.conn.execute("INSERT INTO tenants (id, name, created_at) VALUES (%s, %s, %s)",
                          (tenant_id, name, tenancy._now()))
        return tenant_id

    def disable_tenant(self, tenant_id):
        self.conn.execute("UPDATE tenants SET disabled_at = %s WHERE id = %s AND disabled_at IS NULL",
                          (tenancy._now(), tenant_id))

    def delete_tenant(self, tenant_id):
        """Remove a tenant's rows in every tenant table, its tokens and the tenant, in one transaction. Postgres
        does not overwrite deleted rows in place: their bytes stay in the table files until reused, and in WAL and
        backups (docs/operating.md)."""
        if not TENANT_ID_RE.fullmatch(tenant_id or ""):
            raise ValueError("bad tenant id")
        conn = self.conn
        with conn.transaction():
            if not conn.execute("SELECT 1 FROM tenants WHERE id = %s FOR UPDATE", (tenant_id,)).fetchone():
                raise ValueError("no such tenant")
            for table in TENANT_TABLES:
                conn.execute("DELETE FROM %s WHERE tenant_id = %%s" % table, (tenant_id,))
            conn.execute("DELETE FROM tokens WHERE tenant_id = %s", (tenant_id,))
            conn.execute("DELETE FROM tenants WHERE id = %s", (tenant_id,))

    def tenants(self):
        return [{"id": r[0], "name": r[1], "created_at": _ts(r[2]), "disabled_at": _ts(r[3])} for r in
                self.conn.execute("SELECT id, name, created_at, disabled_at FROM tenants ORDER BY created_at, id")]

    def issue_token(self, tenant_id, kind, label, host=None):
        if kind not in TOKEN_KINDS:
            raise ValueError("token kind must be one of %s" % ", ".join(TOKEN_KINDS))
        if not EMPLOYEE_RE.fullmatch(label or ""):
            raise ValueError("label must be an employee ID (employee-<32 hex>)")
        if not HOST_RE.fullmatch(host or ""):
            raise ValueError("--host: letters, digits and . _ -, at most 64")
        if not self.conn.execute("SELECT 1 FROM tenants WHERE id = %s", (tenant_id,)).fetchone():
            raise ValueError("no such tenant")
        token = "rly_%s_%s" % (kind, secrets.token_urlsafe(32))
        self.conn.execute(
            "INSERT INTO tokens (id, tenant_id, kind, source_label, host, sha256, created_at) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s)",
            ("k_" + secrets.token_hex(8), tenant_id, kind, label, host, token_sha(token), tenancy._now()))
        return token

    def revoke_token(self, token):
        self.conn.execute("UPDATE tokens SET revoked_at = %s WHERE sha256 = %s AND revoked_at IS NULL",
                          (tenancy._now(), token_sha(token)))

    def tokens(self, tenant_id):
        return [{"id": r[0], "label": r[1], "host": r[2], "created_at": _ts(r[3]), "revoked_at": _ts(r[4]),
                 "last_used_at": _ts(r[5])} for r in self.conn.execute(
            "SELECT id, source_label, host, created_at, revoked_at, last_used_at FROM tokens WHERE tenant_id = %s "
            "ORDER BY created_at, id", (tenant_id,))]

    def lookup(self, token):
        row = self.conn.execute(
            "SELECT k.id, k.tenant_id, k.kind, k.source_label, k.host FROM tokens k JOIN tenants t ON t.id = k.tenant_id "
            "WHERE k.sha256 = %s AND k.revoked_at IS NULL AND t.disabled_at IS NULL", (token_sha(token),)).fetchone()
        if row is None:
            return None
        return {"token_id": row[0], "tenant_id": row[1], "kind": row[2], "label": row[3], "host": row[4]}

    def touch(self, token_id, at):
        self.conn.execute("UPDATE tokens SET last_used_at = %s WHERE id = %s", (at, token_id))

    # ---- routes (owner) ---------------------------------------------------------------------------
    def _known_tenant(self, tenant_id):
        if not TENANT_ID_RE.fullmatch(tenant_id or ""):
            raise ValueError("bad tenant id")
        if not self.conn.execute("SELECT 1 FROM tenants WHERE id = %s", (tenant_id,)).fetchone():
            raise ValueError("no such tenant")

    def add_route(self, tenant_id, sender, recipient, both=False):
        for emp in (sender, recipient):
            if not EMPLOYEE_RE.fullmatch(emp or ""):
                raise ValueError("routes are between employee IDs (employee-<32 hex>); humans are not routed")
        self._known_tenant(tenant_id)
        pairs = [(sender, recipient)] + ([(recipient, sender)] if both else [])
        for a, b in pairs:
            self.conn.execute("INSERT INTO routes (tenant_id, sender, recipient, created_at) VALUES (%s, %s, %s, %s) "
                              "ON CONFLICT DO NOTHING", (tenant_id, a, b, tenancy._now()))

    def remove_route(self, tenant_id, sender, recipient):
        self._known_tenant(tenant_id)
        self.conn.execute("DELETE FROM routes WHERE tenant_id = %s AND sender = %s AND recipient = %s",
                          (tenant_id, sender, recipient))

    def routes(self, tenant_id):
        self._known_tenant(tenant_id)
        return [(r[0], r[1]) for r in self.conn.execute(
            "SELECT sender, recipient FROM routes WHERE tenant_id = %s ORDER BY sender, recipient", (tenant_id,))]

    # ---- per request ------------------------------------------------------------------------------
    def tenant(self, tenant_id):
        return PostgresTenant(self, tenant_id)


class PostgresTenant(TenantView):
    """One tenant's rows. Every transaction first sets relay.tenant, so Row Level Security holds the app login to
    this tenant even if a query lost its tenant_id filter."""

    def __init__(self, storage, tenant_id):
        if not TENANT_ID_RE.fullmatch(tenant_id or ""):
            raise ValueError("bad tenant id")
        self.storage = storage
        self.tenant_id = tenant_id
        if not storage.conn.execute("SELECT 1 FROM tenants WHERE id = %s", (tenant_id,)).fetchone():
            raise LookupError("no such tenant")

    @property
    def conn(self):
        return self.storage.conn

    def close(self):
        pass  # the connection belongs to the storage

    def _tx(self):
        """A transaction scoped to this tenant (Row Level Security)."""
        tx = _TenantTx(self.conn, self.tenant_id)
        return tx

    def counter(self, employee, name):
        with self._tx() as conn:
            row = conn.execute("SELECT n FROM counters WHERE tenant_id = %s AND employee = %s AND name = %s",
                               (self.tenant_id, employee, name)).fetchone()
        return row[0] if row else 0

    def _count(self, conn, employee, name):
        conn.execute("INSERT INTO counters (tenant_id, employee, name, n) VALUES (%s, %s, %s, 1) "
                     "ON CONFLICT (tenant_id, employee, name) DO UPDATE SET n = counters.n + 1",
                     (self.tenant_id, employee, name))

    # ---- expiry -------------------------------------------------------------------------------
    def sweep(self, now):
        """Expire unacked mail older than 7 days (body removed). The purge of metadata 30 days after it was done
        deletes rows, so only the owner does it; relay_app's sweep reports purged 0."""
        t = self.tenant_id
        expire_before = now - core.EXPIRE_AFTER
        purge_before = now - core.KEEP_AFTER
        owner = self.storage.is_owner
        purged = 0
        with self._tx() as conn:
            expired = conn.execute(
                "UPDATE messages SET state = 'expired', body = NULL, done_at = %s "
                "WHERE tenant_id = %s AND state IN ('stored', 'fetched') AND created_at <= %s",
                (now, t, expire_before)).rowcount
            conn.execute("UPDATE questions SET state = 'expired' WHERE tenant_id = %s AND state = 'open' "
                         "AND created_at <= %s", (t, purge_before))
            if owner:
                gone = [r[0] for r in conn.execute(
                    "DELETE FROM messages WHERE tenant_id = %s AND done_at IS NOT NULL AND done_at <= %s RETURNING id",
                    (t, purge_before))]
                purged = len(gone)
                if gone:
                    conn.execute("DELETE FROM message_ids WHERE tenant_id = %s AND id = ANY(%s)", (t, gone))
                conn.execute("DELETE FROM questions WHERE tenant_id = %s AND created_at <= %s AND NOT EXISTS "
                             "(SELECT 1 FROM messages m WHERE m.tenant_id = questions.tenant_id "
                             "AND m.id = questions.envelope_id)", (t, purge_before))
        return {"expired": expired, "purged": purged}

    # ---- send ---------------------------------------------------------------------------------
    def send(self, lines, label, now, mailbox_cap=core.MAILBOX_CAP):
        results = []
        with self._tx() as conn:
            for text in lines:
                if not text.strip():
                    continue
                try:
                    env = json.loads(text)
                except ValueError:
                    results.append({"id": None, "result": "rejected", "error": "bad_json", "retry": False})
                    continue
                env_id = env.get("id") if isinstance(env, dict) and isinstance(env.get("id"), str) else None
                try:
                    results.append(self._send_one(conn, env, label, now, mailbox_cap))
                except Reject as exc:
                    if exc.error == "id_conflict":
                        self._count(conn, label, "id_conflict")
                    results.append({"id": env_id, "result": "rejected", "error": exc.error, "retry": exc.retry})
        return {"results": results}

    def _routed(self, conn, sender, recipient):
        return conn.execute("SELECT 1 FROM routes WHERE tenant_id = %s AND sender = %s AND recipient = %s",
                            (self.tenant_id, sender, recipient)).fetchone() is not None

    def _question(self, conn, envelope_id):
        return conn.execute("SELECT asker, recipient, question_id, state FROM questions WHERE tenant_id = %s "
                            "AND envelope_id = %s", (self.tenant_id, envelope_id)).fetchone()

    def _send_one(self, conn, env, label, now, mailbox_cap):
        t = self.tenant_id
        validate_envelope(env)
        if env["from"] != label:
            raise Reject("from_mismatch")
        if not EMPLOYEE_RE.fullmatch(env["to"]):
            raise Reject("bad_address")
        sha = hashlib.sha256(canonical(env).encode("utf-8")).hexdigest()
        row = conn.execute("SELECT payload_sha256, sender FROM message_ids WHERE tenant_id = %s AND id = %s",
                           (t, env["id"])).fetchone()
        if row is not None:
            return self._seen(row, sha, label, env["id"])
        body = env["body"].encode("utf-8")
        if len(body) > core.MAX_BODY:
            raise Reject("body_too_large")
        if not self._routed(conn, label, env["to"]):
            raise Reject("not_routed")
        waiting = conn.execute("SELECT count(*) FROM messages WHERE tenant_id = %s AND recipient = %s AND state IN "
                               "('stored', 'fetched')", (t, env["to"])).fetchone()[0]
        if waiting >= mailbox_cap:
            raise Reject("mailbox_full", retry=True)
        # Claim the id first. Another copy sending the same id at once waits here for that transaction, then
        # sees its row: the second send is a duplicate or a conflict, never a second message.
        claimed = conn.execute("INSERT INTO message_ids (tenant_id, id, sender, payload_sha256, created_at) "
                               "VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING RETURNING id",
                               (t, env["id"], label, sha, now)).fetchone()
        if claimed is None:
            row = conn.execute("SELECT payload_sha256, sender FROM message_ids WHERE tenant_id = %s AND id = %s",
                               (t, env["id"])).fetchone()
            return self._seen(row, sha, label, env["id"])
        answers, correlated, answers_envelope = correlate(env, lambda i: self._question(conn, i),
                                                          lambda s, r: self._routed(conn, s, r))
        meta = {k: v for k, v in env.items() if k not in ("body", "answers")}
        conn.execute(
            "INSERT INTO messages (tenant_id, id, sender, recipient, kind, payload_sha256, meta, body, body_encoding, "
            "answers, correlated, answers_envelope, state, created_at) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'stored', %s)",
            (t, env["id"], label, env["to"], env["kind"], sha, canonical(meta), body, BODY_ENCODING, answers,
             correlated, answers_envelope, now))
        if env["kind"] == "question":
            conn.execute(
                "INSERT INTO questions (tenant_id, envelope_id, asker, recipient, question_id, state, created_at) "
                "VALUES (%s, %s, %s, %s, %s, 'open', %s)", (t, env["id"], label, env["to"], env["question_id"], now))
        return {"id": env["id"], "result": "accepted"}

    @staticmethod
    def _seen(row, sha, label, env_id):
        if row[0] == sha and row[1] == label:
            return {"id": env_id, "result": "duplicate"}
        raise Reject("id_conflict")

    # ---- inbox --------------------------------------------------------------------------------
    def inbox(self, label, limit, after_seq, now):
        """All unacked envelopes for this employee, oldest first. Fetching is never an ack (L1)."""
        t = self.tenant_id
        with self._tx() as conn:
            rows = conn.execute(
                "SELECT seq, id, meta, body, body_encoding, answers, created_at FROM messages WHERE tenant_id = %s "
                "AND recipient = %s AND state IN ('stored', 'fetched') AND seq > %s ORDER BY seq LIMIT %s",
                (t, label, after_seq, limit + 1)).fetchall()
            page, more = rows[:limit], len(rows) > limit
            out = []
            for seq, env_id, meta, body, encoding, answers, created_at in page:
                if encoding != BODY_ENCODING:
                    raise SchemaError("message %s has body encoding %r, which this relay cannot read" % (env_id,
                                                                                                         encoding))
                env = json.loads(meta)
                env["body"] = bytes(body).decode("utf-8")
                if answers is not None:
                    env["answers"] = answers
                out.append(env)
                conn.execute("UPDATE messages SET state = 'fetched', fetched_at = COALESCE(fetched_at, %s) "
                             "WHERE tenant_id = %s AND created_at = %s AND id = %s AND state = 'stored'",
                             (now, t, created_at, env_id))
        return {"envelopes": out, "next_page": ("p%d" % page[-1][0]) if more else None}

    # ---- ack ----------------------------------------------------------------------------------
    def ack(self, items, label, now):
        t = self.tenant_id
        results = []
        with self._tx() as conn:
            for item in items:
                item_id = item.get("id") if isinstance(item, dict) else None
                if not valid_ack(item):
                    results.append({"id": item_id if isinstance(item_id, str) else None, "result": "invalid"})
                    continue
                row = conn.execute("SELECT state, answers_envelope, kind, created_at FROM messages WHERE tenant_id = %s "
                                   "AND id = %s AND recipient = %s FOR UPDATE", (t, item["id"], label)).fetchone()
                if row is None or row[0] == "expired":
                    results.append({"id": item["id"], "result": "unknown"})
                    continue
                if row[0] in ("acked", "rejected"):
                    results.append({"id": item["id"], "result": "ok"})
                    continue
                accepted = item["result"] in ("accepted", "duplicate")
                if accepted and (row[2] == "hop") != ("event_id" not in item) or (row[2] == "hop" and "plain" in item):
                    # R4b: a hop's accepted ack has no event_id; every other accepted ack names the recipient's event.
                    results.append({"id": item["id"], "result": "invalid"})
                    continue
                key = (t, row[3], item["id"])
                if accepted:
                    plain = bool(item.get("plain"))
                    conn.execute("UPDATE messages SET state = 'acked', body = NULL, done_at = %s, event_id = %s, "
                                 "correlated = CASE WHEN %s AND correlated IS NOT NULL THEN 0 ELSE correlated END, "
                                 "late_reply = %s WHERE tenant_id = %s AND created_at = %s AND id = %s",
                                 (now, item.get("event_id"), plain, 1 if item.get("late_reply") else 0) + key)
                    closes = True
                else:
                    conn.execute("UPDATE messages SET state = 'rejected', body = NULL, done_at = %s, error = %s, "
                                 "late_reply = %s WHERE tenant_id = %s AND created_at = %s AND id = %s",
                                 (now, item["error"], 1 if item.get("late_reply") else 0) + key)
                    closes = bool(item.get("late_reply"))
                if closes and row[1] is not None:
                    conn.execute("UPDATE questions SET state = 'answered' WHERE tenant_id = %s AND envelope_id = %s "
                                 "AND asker = %s AND state = 'open'", (t, row[1], label))
                results.append({"id": item["id"], "result": "ok"})
        return {"results": results}

    # ---- operator export --------------------------------------------------------------------------
    def export_metadata(self):
        """Routes, message metadata and questions, one dict per line, in that order. No body, ever (T8)."""
        t = self.tenant_id
        with self._tx() as conn:
            routes = conn.execute("SELECT sender, recipient, created_at FROM routes WHERE tenant_id = %s "
                                  "ORDER BY sender, recipient", (t,)).fetchall()
            envs = conn.execute("SELECT %s FROM messages WHERE tenant_id = %%s ORDER BY seq"
                                % ", ".join(core.EXPORT_ENVELOPE_COLUMNS), (t,)).fetchall()
            questions = conn.execute("SELECT %s FROM questions WHERE tenant_id = %%s ORDER BY created_at, envelope_id"
                                     % ", ".join(core.EXPORT_QUESTION_COLUMNS), (t,)).fetchall()
        for sender, recipient, created_at in routes:
            yield {"type": "route", "sender": sender, "recipient": recipient, "created_at": _ts(created_at)}
        for row in envs:
            item = {"type": "envelope"}
            item.update((k, _ts(v) if isinstance(v, datetime) else v)
                        for k, v in zip(core.EXPORT_ENVELOPE_COLUMNS, row))
            yield item
        for row in questions:
            item = {"type": "question"}
            item.update((k, _ts(v) if isinstance(v, datetime) else v)
                        for k, v in zip(core.EXPORT_QUESTION_COLUMNS, row))
            yield item

    # ---- status -------------------------------------------------------------------------------
    def status(self, ids, label):
        out = []
        with self._tx() as conn:
            for env_id in ids:
                row = conn.execute("SELECT state, event_id, error, correlated, recipient FROM messages "
                                   "WHERE tenant_id = %s AND id = %s AND sender = %s",
                                   (self.tenant_id, env_id, label)).fetchone()
                if row is None:
                    out.append({"id": env_id, "state": "unknown"})
                    continue
                item = {"id": env_id, "state": row[0], "recipient": row[4]}
                if row[1] is not None:
                    item["event_id"] = row[1]
                if row[2] is not None:
                    item["error"] = row[2]
                if row[3] is not None:
                    item["correlated"] = bool(row[3])
                out.append(item)
        return {"statuses": out}


class _TenantTx(object):
    """`with` block: one transaction whose relay.tenant setting is this tenant (set_config ..., true = local)."""

    def __init__(self, conn, tenant_id):
        self.conn = conn
        self.tenant_id = tenant_id
        self.tx = None

    def __enter__(self):
        self.tx = self.conn.transaction()
        self.tx.__enter__()
        self.conn.execute("SELECT set_config('relay.tenant', %s, true)", (self.tenant_id,))
        return self.conn

    def __exit__(self, *exc):
        return self.tx.__exit__(*exc)
