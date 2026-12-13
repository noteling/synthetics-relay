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
from datetime import datetime, timedelta, timezone

from contextlib import contextmanager

from .. import core, tenancy
from ..core import Reject, ack_event_ok, canonical, correlate, valid_ack, validate_envelope
from ..tenancy import EMPLOYEE_RE, HOST_RE, TENANT_ID_RE, TOKEN_KINDS, format_ts, token_sha
from . import pennant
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
# pg_advisory_xact_lock(int4, int4) class for the per-(tenant, recipient) send lock (d7). The two-key form has its
# own key space, apart from LOCK_KEY's one-bigint form.
RECIPIENT_LOCK_CLASS = 0x72656C  # "rel"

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
TENANT_TABLES = ("pennant", "questions", "messages", "message_ids", "routes", "counters")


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
    (2, "S3: leases, retention, rate buckets; relay_app rights on rate_buckets", (
        "ALTER TABLE messages ADD COLUMN lease_until timestamptz",
        "ALTER TABLE messages ADD COLUMN lease_holder text",
        "ALTER TABLE messages ADD COLUMN attempts integer NOT NULL DEFAULT 0",
        "ALTER TABLE messages DROP CONSTRAINT messages_state_check",
        "UPDATE messages SET state = 'leased' WHERE state = 'fetched'",
        "UPDATE messages SET state = 'delivered' WHERE state = 'acked'",
        "ALTER TABLE messages ADD CONSTRAINT messages_state_check "
        "CHECK (state IN ('stored', 'leased', 'delivered', 'rejected', 'expired'))",
        "ALTER TABLE tenants ADD COLUMN retention_days integer CHECK (retention_days > 0)",
        "CREATE TABLE rate_buckets (token_id text PRIMARY KEY, level double precision NOT NULL, "
        "updated_at timestamptz NOT NULL)",
        "GRANT SELECT, INSERT, UPDATE ON rate_buckets TO relay_app",
    )),
    (3, "Pennant queue", pennant.schema("BIGSERIAL") + (
        "ALTER TABLE pennant ENABLE ROW LEVEL SECURITY",
        _policy("pennant"),
        "GRANT SELECT, INSERT, UPDATE (state, body) ON pennant TO relay_app",
        "GRANT USAGE ON SEQUENCE pennant_seq_seq TO relay_app",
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
            # e7: the tenant's tokens go next, and their rate buckets with them.
            conn.execute("DELETE FROM rate_buckets WHERE token_id IN (SELECT id FROM tokens WHERE tenant_id = %s)",
                         (tenant_id,))
            conn.execute("DELETE FROM tokens WHERE tenant_id = %s", (tenant_id,))
            conn.execute("DELETE FROM tenants WHERE id = %s", (tenant_id,))

    def tenants(self):
        return [{"id": r[0], "name": r[1], "created_at": _ts(r[2]), "disabled_at": _ts(r[3]), "retention_days": r[4]}
                for r in self.conn.execute("SELECT id, name, created_at, disabled_at, retention_days FROM tenants "
                                           "ORDER BY created_at, id")]

    def set_retention(self, tenant_id, days):
        """Owner only: relay_app has no UPDATE on tenants."""
        days = core.check_retention(days)
        self._known_tenant(tenant_id)
        self.conn.execute("UPDATE tenants SET retention_days = %s WHERE id = %s", (days, tenant_id))

    def check_clock(self, local_now):
        """Seconds this copy's clock is ahead of the database's (negative: behind). serve refuses > 5 s (Q6)."""
        db_now = self.conn.execute("SELECT now()").fetchone()[0]
        return (local_now - db_now).total_seconds()

    def rate_take(self, token_id, now, rate, burst):
        """Token bucket per token in rate_buckets; the row lock makes copies take turns (P0 r1 §4)."""
        conn = self.conn
        with conn.transaction():
            conn.execute("INSERT INTO rate_buckets (token_id, level, updated_at) VALUES (%s, %s, %s) "
                         "ON CONFLICT (token_id) DO NOTHING", (token_id, float(burst), now))
            level, last = conn.execute("SELECT level, updated_at FROM rate_buckets WHERE token_id = %s FOR UPDATE",
                                       (token_id,)).fetchone()
            level, wait = core.rate_level(level, last, now, float(rate), float(burst))
            conn.execute("UPDATE rate_buckets SET level = %s, updated_at = %s WHERE token_id = %s",
                         (level, now, token_id))
        return wait

    def issue_token(self, tenant_id, kind, label, host=None):
        if kind not in TOKEN_KINDS:
            raise ValueError("token kind must be one of %s" % ", ".join(TOKEN_KINDS))
        if kind == "pennant-hub":
            if label != "hub":
                raise ValueError("pennant-hub requires literal hub in place of an employee")
        elif not EMPLOYEE_RE.fullmatch(label or ""):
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

    def revoke_token_id(self, tenant_id, token_id):
        cur = self.conn.execute("UPDATE tokens SET revoked_at = %s WHERE tenant_id = %s AND id = %s AND revoked_at "
                                "IS NULL", (tenancy._now(), tenant_id, token_id))
        return cur.rowcount == 1

    def tokens(self, tenant_id):
        return [{"id": r[0], "label": r[1], "host": r[2], "created_at": _ts(r[3]), "revoked_at": _ts(r[4]),
                 "last_used_at": _ts(r[5]), "kind": r[6]} for r in self.conn.execute(
            "SELECT id, source_label, host, created_at, revoked_at, last_used_at, kind FROM tokens WHERE tenant_id = %s "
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

    # ---- migrate-legacy (S6; owner) ---------------------------------------------------------------
    def import_tenant(self, bundle, resume=False):
        """Owner only. Messages keep the legacy order (seq is generated in that order); months before the first
        partition land in messages_default, which ensure_partitions moves out when it creates their month."""
        tenant = bundle["tenant"]
        t = tenant["id"]
        if not TENANT_ID_RE.fullmatch(t or ""):
            raise ValueError("bad tenant id")
        if not self.is_owner:
            raise PermissionError("only the owner login (%s) runs migrate-legacy" % OWNER_ROLE)
        ts = tenancy.parse_ts
        opt = lambda v: None if v is None else ts(v)
        with _TenantTx(self.conn, t) as conn:
            conn.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_KEY,))
            if conn.execute("SELECT 1 FROM tenants WHERE id = %s", (t,)).fetchone() and not resume:
                raise ValueError("tenant %s is already here; run again with --resume to copy only what is missing" % t)
            conn.execute("INSERT INTO tenants (id, name, created_at, disabled_at) VALUES (%s, %s, %s, %s) "
                         "ON CONFLICT DO NOTHING", (t, tenant["name"], ts(tenant["created_at"]),
                                                    opt(tenant["disabled_at"])))
            for k in bundle["tokens"]:
                conn.execute("INSERT INTO tokens (id, tenant_id, kind, source_label, host, sha256, created_at, "
                             "revoked_at, last_used_at) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) "
                             "ON CONFLICT DO NOTHING",
                             (k["id"], t, k["kind"], k["source_label"], k["host"], k["sha256"], ts(k["created_at"]),
                              opt(k["revoked_at"]), opt(k["last_used_at"])))
            for r in bundle["routes"]:
                conn.execute("INSERT INTO routes (tenant_id, sender, recipient, created_at) VALUES (%s, %s, %s, %s) "
                             "ON CONFLICT DO NOTHING", (t, r["sender"], r["recipient"], ts(r["created_at"])))
            for e in bundle["envelopes"]:
                created = ts(e["created_at"])
                claimed = conn.execute("INSERT INTO message_ids (tenant_id, id, sender, payload_sha256, created_at) "
                                       "VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING RETURNING id",
                                       (t, e["id"], e["sender"], e["payload_sha256"], created)).fetchone()
                if claimed is None:
                    continue      # already copied (resume)
                body = None if e["body"] is None else e["body"].encode("utf-8")
                conn.execute(
                    "INSERT INTO messages (tenant_id, id, sender, recipient, kind, payload_sha256, meta, body, "
                    "body_encoding, answers, correlated, answers_envelope, state, created_at, fetched_at, done_at, "
                    "event_id, error, late_reply) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, "
                    "%s, %s, %s, %s)",
                    (t, e["id"], e["sender"], e["recipient"], e["kind"], e["payload_sha256"], e["meta"], body,
                     BODY_ENCODING, e["answers"], e["correlated"], e["answers_envelope"], e["state"], created,
                     opt(e["fetched_at"]), opt(e["done_at"]), e["event_id"], e["error"], e["late_reply"] or 0))
            for q in bundle["questions"]:
                conn.execute("INSERT INTO questions (tenant_id, envelope_id, asker, recipient, question_id, state, "
                             "created_at) VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
                             (t, q["envelope_id"], q["asker"], q["recipient"], q["question_id"], q["state"],
                              ts(q["created_at"])))
            for c in bundle["counters"]:
                conn.execute("INSERT INTO counters (tenant_id, employee, name, n) VALUES (%s, %s, %s, %s) "
                             "ON CONFLICT DO NOTHING", (t, c["employee"], c["name"], c["n"]))

    def table_counts(self, tenant_id):
        self._known_tenant(tenant_id)
        out = {}
        with _TenantTx(self.conn, tenant_id) as conn:
            for name, table in (("tokens", "tokens"), ("routes", "routes"), ("envelopes", "messages"),
                                ("questions", "questions"), ("counters", "counters")):
                out[name] = conn.execute("SELECT count(*) FROM %s WHERE tenant_id = %%s" % table,
                                         (tenant_id,)).fetchone()[0]
        return out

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

    def pennant(self):
        return pennant.Queue(self.tenant_id, self._pennant_tx)

    @contextmanager
    def _pennant_tx(self, mailbox=None):
        with self._tx() as conn:
            if mailbox:
                # Serialize admission to one queue across copies (SQLite uses BEGIN IMMEDIATE).
                conn.execute("SELECT pg_advisory_xact_lock(%s, hashtext(%s))",
                             (0x70656E, ":".join((self.tenant_id,) + mailbox)))
            yield lambda sql, args: conn.execute(sql.replace("?", "%s"), args)

    def counter(self, employee, name):
        with self._tx() as conn:
            row = conn.execute("SELECT n FROM counters WHERE tenant_id = %s AND employee = %s AND name = %s",
                               (self.tenant_id, employee, name)).fetchone()
        return row[0] if row else 0

    def _count(self, conn, employee, name):
        conn.execute("INSERT INTO counters (tenant_id, employee, name, n) VALUES (%s, %s, %s, 1) "
                     "ON CONFLICT (tenant_id, employee, name) DO UPDATE SET n = counters.n + 1",
                     (self.tenant_id, employee, name))

    # ---- expiry and purge -------------------------------------------------------------------------
    def sweep(self, now, purge=False):
        """Expire unacked mail older than 7 days, once (body kept, Q3); any copy may. With purge (the owner's
        `relay sweep --purge` only, Q9): delete done rows older than the tenant's retention and their message_ids.
        relay_app has no DELETE, so its purge is refused before anything runs."""
        t = self.tenant_id
        if purge and not self.storage.is_owner:
            raise PermissionError("only the owner login purges (relay sweep --purge)")
        purged = 0
        with self._tx() as conn:
            expired = conn.execute(
                "UPDATE messages SET state = 'expired', done_at = %s "
                "WHERE tenant_id = %s AND state IN ('stored', 'leased') AND created_at <= %s",
                (now, t, now - core.EXPIRE_AFTER)).rowcount
            conn.execute("UPDATE questions SET state = 'expired' WHERE tenant_id = %s AND state = 'open' "
                         "AND created_at <= %s", (t, now - core.KEEP_AFTER))
            if purge:
                days = conn.execute("SELECT retention_days FROM tenants WHERE id = %s", (t,)).fetchone()[0]
                if days is not None:
                    gone = [r[0] for r in conn.execute(
                        "DELETE FROM messages WHERE tenant_id = %s AND state IN ('delivered', 'rejected', 'expired') "
                        "AND done_at <= %s RETURNING id", (t, now - timedelta(days=days)))]
                    purged = len(gone)
                    if gone:
                        conn.execute("DELETE FROM message_ids WHERE tenant_id = %s AND id = ANY(%s)", (t, gone))
                    conn.execute("DELETE FROM questions WHERE tenant_id = %s AND NOT EXISTS "
                                 "(SELECT 1 FROM messages m WHERE m.tenant_id = questions.tenant_id "
                                 "AND m.id = questions.envelope_id)", (t,))
                # e7: a revoked token never takes from its bucket again.
                conn.execute("DELETE FROM rate_buckets WHERE token_id IN (SELECT id FROM tokens WHERE "
                             "tenant_id = %s AND revoked_at IS NOT NULL)", (t,))
        return {"expired": expired, "purged": purged}

    # ---- send ---------------------------------------------------------------------------------
    def send(self, lines, label, now, mailbox_cap=core.MAILBOX_CAP):
        results = []
        with self._tx() as conn:
            self._lock_recipients(conn, _recipients(lines))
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

    def _lock_recipients(self, conn, recipients):
        """d7: hold a transaction lock per (tenant, recipient) of the batch, in sorted order (two batches naming the
        same recipients cannot deadlock), so the mailbox count and the insert are one step across copies and the
        cap is exact. Released at commit or rollback."""
        for recipient in sorted(set(recipients)):
            conn.execute("SELECT pg_advisory_xact_lock(%s, hashtext(%s))",
                         (RECIPIENT_LOCK_CLASS, self.tenant_id + "/" + recipient))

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
                               "('stored', 'leased')", (t, env["to"])).fetchone()[0]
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
    def inbox(self, label, limit, after_seq, now, lease_s=core.LEASE_S, holder=""):
        """Leased pickup (P0 r1 §3.1): stored envelopes and fetched ones whose lease has run out, oldest first,
        FOR UPDATE SKIP LOCKED so two copies picking up for one employee at once get different rows; each returned
        one is leased to holder for lease_s seconds. Fetching is never an ack (L1)."""
        core.check_lease(lease_s)
        t = self.tenant_id
        with self._tx() as conn:
            rows = conn.execute(
                "SELECT seq, id, meta, body, body_encoding, answers, created_at FROM messages WHERE tenant_id = %s "
                "AND recipient = %s AND (state = 'stored' OR (state = 'leased' AND (lease_until IS NULL OR "
                "lease_until <= %s))) AND seq > %s ORDER BY seq LIMIT %s FOR UPDATE SKIP LOCKED",
                (t, label, now, after_seq, limit + 1)).fetchall()
            page, more = rows[:limit], len(rows) > limit
            out = []
            until = now + timedelta(seconds=lease_s)
            for seq, env_id, meta, body, encoding, answers, created_at in page:
                if encoding != BODY_ENCODING:
                    raise SchemaError("message %s has body encoding %r, which this relay cannot read" % (env_id,
                                                                                                         encoding))
                env = json.loads(meta)
                env["body"] = bytes(body).decode("utf-8")
                if answers is not None:
                    env["answers"] = answers
                out.append(env)
                conn.execute("UPDATE messages SET state = 'leased', fetched_at = COALESCE(fetched_at, %s), "
                             "lease_until = %s, lease_holder = %s, attempts = attempts + 1 "
                             "WHERE tenant_id = %s AND created_at = %s AND id = %s", (now, until, holder, t,
                                                                                       created_at, env_id))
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
                if row[0] in ("delivered", "rejected"):
                    results.append({"id": item["id"], "result": "ok"})
                    continue
                accepted = item["result"] in ("accepted", "duplicate")
                if accepted and not ack_event_ok(row[2], item):
                    # R4b: a hop's ack has no event_id; a team step only with plain (T2); others name the event.
                    results.append({"id": item["id"], "result": "invalid"})
                    continue
                key = (t, row[3], item["id"])
                if accepted:
                    plain = bool(item.get("plain"))
                    conn.execute("UPDATE messages SET state = 'delivered', done_at = %s, event_id = %s, "
                                 "correlated = CASE WHEN %s AND correlated IS NOT NULL THEN 0 ELSE correlated END, "
                                 "late_reply = %s WHERE tenant_id = %s AND created_at = %s AND id = %s",
                                 (now, item.get("event_id"), plain, 1 if item.get("late_reply") else 0) + key)
                    closes = True
                else:
                    conn.execute("UPDATE messages SET state = 'rejected', done_at = %s, error = %s, "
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
                item = {"id": env_id, "state": core.wire_state(row[0]), "recipient": row[4]}
                if row[1] is not None:
                    item["event_id"] = row[1]
                if row[2] is not None:
                    item["error"] = row[2]
                if row[3] is not None:
                    item["correlated"] = bool(row[3])
                out.append(item)
        return {"statuses": out}


def _recipients(lines):
    """The `to` of every line that parses as an envelope (the lines are validated one by one later)."""
    out = []
    for text in lines:
        try:
            env = json.loads(text)
        except ValueError:
            continue
        if isinstance(env, dict) and isinstance(env.get("to"), str):
            out.append(env["to"])
    return out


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
