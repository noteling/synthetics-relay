"""Single-box backend (P0 r1 S1): one SQLite file, data_dir/relay.sqlite3, mode 0600, for tenants, tokens and every
tenant's routes, envelopes, questions and counters. Every tenant table carries tenant_id and every query filters on
it; the tenant comes from the token scope only.

Envelope states (the v1 wire names): stored -> fetched (leased) -> acked | rejected, or stored/fetched -> expired
after 7 days. A pickup leases what it returns (S3, P0 r1 §3.1): a fetched row whose lease is live is not handed out
again; once the lease has run out the next pickup returns it with one more attempt. The body is kept on ack, reject
and expiry (§3.2, Q3). Only the operator's `relay sweep --purge` deletes rows: done ones older than the tenant's
retention_days (NULL keeps them); the deleted bodies are zeroed (secure_delete, then a WAL checkpoint).

Migrations are versioned (schema_migrations: version, name, sha256 of the statements, applied_at). On a single box
the relay applies the missing ones when it opens the file; a database recording a migration this code does not
have, or a different one under the same version, is refused.
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import stat
import time
from datetime import timedelta

from contextlib import contextmanager

from .. import core, tenancy
from ..core import Reject, ack_event_ok, canonical, correlate, valid_ack, validate_envelope
from ..tenancy import EMPLOYEE_RE, TENANT_ID_RE, _connect, format_ts
from . import pennant
from .base import LegacyLayout, SchemaError, Storage, TenantView

LEGACY_NAMES = ("control.sqlite3", "tenants")

MIGRATIONS = (
    (1, "one file: tenants, tokens, and the tenant tables with tenant_id", (
        "CREATE TABLE tenants (id TEXT PRIMARY KEY, name TEXT NOT NULL, created_at TEXT NOT NULL, disabled_at TEXT)",
        "CREATE TABLE tokens (id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL REFERENCES tenants(id), "
        "kind TEXT NOT NULL, source_label TEXT NOT NULL, host TEXT NOT NULL, sha256 TEXT NOT NULL UNIQUE, "
        "created_at TEXT NOT NULL, revoked_at TEXT, last_used_at TEXT)",
        "CREATE TABLE routes (tenant_id TEXT NOT NULL REFERENCES tenants(id), sender TEXT NOT NULL, "
        "recipient TEXT NOT NULL, created_at TEXT NOT NULL, PRIMARY KEY (tenant_id, sender, recipient))",
        "CREATE TABLE envelopes (seq INTEGER PRIMARY KEY AUTOINCREMENT, "
        "tenant_id TEXT NOT NULL REFERENCES tenants(id), id TEXT NOT NULL, sender TEXT NOT NULL, "
        "recipient TEXT NOT NULL, kind TEXT NOT NULL, payload_sha256 TEXT NOT NULL, meta TEXT NOT NULL, body TEXT, "
        "answers TEXT, correlated INTEGER, answers_envelope TEXT, state TEXT NOT NULL, created_at TEXT NOT NULL, "
        "fetched_at TEXT, done_at TEXT, event_id TEXT, error TEXT, late_reply INTEGER NOT NULL DEFAULT 0, "
        "UNIQUE (tenant_id, id))",
        "CREATE INDEX envelopes_inbox ON envelopes(tenant_id, recipient, state, seq)",
        "CREATE INDEX envelopes_state ON envelopes(tenant_id, state, created_at)",
        "CREATE INDEX envelopes_done ON envelopes(tenant_id, done_at)",
        "CREATE TABLE questions (tenant_id TEXT NOT NULL REFERENCES tenants(id), envelope_id TEXT NOT NULL, "
        "asker TEXT NOT NULL, recipient TEXT NOT NULL, question_id TEXT NOT NULL, state TEXT NOT NULL, "
        "created_at TEXT NOT NULL, PRIMARY KEY (tenant_id, envelope_id))",
        "CREATE TABLE counters (tenant_id TEXT NOT NULL REFERENCES tenants(id), employee TEXT NOT NULL, "
        "name TEXT NOT NULL, n INTEGER NOT NULL, PRIMARY KEY (tenant_id, employee, name))",
    )),
    (2, "S3: leases, retention, rate buckets", (
        "ALTER TABLE envelopes ADD COLUMN lease_until TEXT",
        "ALTER TABLE envelopes ADD COLUMN lease_holder TEXT",
        "ALTER TABLE envelopes ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0",
        "UPDATE envelopes SET state = 'leased' WHERE state = 'fetched'",
        "UPDATE envelopes SET state = 'delivered' WHERE state = 'acked'",
        "ALTER TABLE tenants ADD COLUMN retention_days INTEGER",
        "CREATE TABLE rate_buckets (token_id TEXT PRIMARY KEY, level REAL NOT NULL, updated_at TEXT NOT NULL)",
    )),
    (3, "Pennant queue", pennant.schema("INTEGER")),
)

# How long opening waits for another process that is switching a brand-new file to WAL (the same as _connect's
# busy timeout). That PRAGMA does not use SQLite's busy handler, so several processes opening a new file at once
# would otherwise fail with "database is locked". Once the file is in WAL mode the PRAGMA takes no lock.
OPEN_WAIT_S = 30.0

# Tenant tables, children first: delete_tenant removes these rows before the tokens and the tenant.
TENANT_TABLES = ("pennant", "questions", "envelopes", "routes", "counters")


def migration_sha(statements):
    return hashlib.sha256("\n;\n".join(statements).encode("utf-8")).hexdigest()


class SqliteStorage(tenancy.Control, Storage):
    """tenancy.Control (vendored tenants and tokens) plus the tenant tables, routes and migrations."""

    backend = "sqlite"
    migrations = MIGRATIONS

    def _prepare(self):
        if not os.path.exists(self.path):
            found = [n for n in LEGACY_NAMES if os.path.lexists(os.path.join(self.data_dir, n))]
            if found:
                raise LegacyLayout("%s holds the pre-r1 layout (%s) and no %s; nothing opened. Copy it with "
                                   "`relay migrate-legacy` (P0 r1 S6)" % (self.data_dir, ", ".join(found),
                                                                          tenancy.DB_FILE))
        os.makedirs(self.data_dir, exist_ok=True)
        # The file is created owner-only whatever the umask; O_NOFOLLOW refuses a planted symlink.
        fd = os.open(self.path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        try:
            if stat.S_IMODE(os.fstat(fd).st_mode) != 0o600:
                os.fchmod(fd, 0o600)
        finally:
            os.close(fd)
        self.migrate()

    @property
    def conn(self):
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = self._connect_waiting()
            conn.execute("PRAGMA secure_delete=ON")
            self._local.conn = conn
        return conn

    def _connect_waiting(self):
        deadline = time.monotonic() + OPEN_WAIT_S
        delay = 0.005
        while True:
            try:
                return _connect(self.path)
            except sqlite3.OperationalError as exc:
                if "locked" not in str(exc) or time.monotonic() >= deadline:
                    raise
            time.sleep(delay)
            delay = min(delay * 2, 0.25)

    # ---- migrations -----------------------------------------------------------------------------
    def _applied(self):
        return {r[0]: r[1] for r in self.conn.execute("SELECT version, sha256 FROM schema_migrations")}

    def _check(self, applied):
        known = {v: migration_sha(stmts) for v, _name, stmts in self.migrations}
        for version, sha in sorted(applied.items()):
            if version not in known:
                raise SchemaError("database has migration %d, which this relay does not know; use a newer relay"
                                  % version)
            if known[version] != sha:
                raise SchemaError("migration %d in the database differs from this relay's" % version)

    def migrate(self, target=None):
        conn = self.conn
        conn.execute("CREATE TABLE IF NOT EXISTS schema_migrations (version INTEGER PRIMARY KEY, "
                     "name TEXT NOT NULL, sha256 TEXT NOT NULL, applied_at TEXT NOT NULL)")
        self._check(self._applied())
        done = []
        for version, name, statements in self.migrations:
            if target is not None and version > target:
                break
            if version in self._applied():
                continue
            conn.execute("BEGIN IMMEDIATE")
            try:
                applied = self._applied()  # again under the write lock: two processes opening at once apply it once
                self._check(applied)
                if version not in applied:
                    for statement in statements:
                        conn.execute(statement)
                    conn.execute("INSERT INTO schema_migrations (version, name, sha256, applied_at) "
                                 "VALUES (?, ?, ?, ?)", (version, name, migration_sha(statements),
                                                         format_ts(tenancy._now())))
                    done.append(version)
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
        return done

    def schema_version(self):
        applied = self._applied()
        return max(applied) if applied else 0

    def ensure_partitions(self, now):
        return []  # one file, no partitions

    def check_clock(self, local_now):
        """One box: the database clock is this machine's clock."""
        return 0.0

    def rate_take(self, token_id, now, rate, burst):
        """Token bucket per token in the database, so every process on the file shares it (P0 r1 §4)."""
        conn = self.conn
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute("SELECT level, updated_at FROM rate_buckets WHERE token_id = ?", (token_id,)).fetchone()
            level, wait = core.rate_level(row[0] if row else None, tenancy.parse_ts(row[1]) if row else now, now,
                                          float(rate), float(burst))
            conn.execute("INSERT INTO rate_buckets (token_id, level, updated_at) VALUES (?, ?, ?) "
                         "ON CONFLICT(token_id) DO UPDATE SET level = excluded.level, updated_at = excluded.updated_at",
                         (token_id, level, format_ts(now)))
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        return wait

    # ---- tenants --------------------------------------------------------------------------------
    def tenants(self):
        return [{"id": r[0], "name": r[1], "created_at": r[2], "disabled_at": r[3], "retention_days": r[4]}
                for r in self.conn.execute("SELECT id, name, created_at, disabled_at, retention_days FROM tenants "
                                           "ORDER BY created_at, id")]

    def set_retention(self, tenant_id, days):
        days = core.check_retention(days)
        self._known_tenant(tenant_id)
        self.conn.execute("UPDATE tenants SET retention_days = ? WHERE id = ?", (days, tenant_id))

    def _delete_tenant_rows(self, conn, tenant_id):
        for table in TENANT_TABLES:
            conn.execute("DELETE FROM %s WHERE tenant_id = ?" % table, (tenant_id,))
        # e7: the tenant's tokens go next, and their rate buckets with them.
        conn.execute("DELETE FROM rate_buckets WHERE token_id IN (SELECT id FROM tokens WHERE tenant_id = ?)",
                     (tenant_id,))

    # ---- migrate-legacy (S6) --------------------------------------------------------------------
    def import_tenant(self, bundle, resume=False):
        tenant = bundle["tenant"]
        t = tenant["id"]
        if not TENANT_ID_RE.fullmatch(t or ""):
            raise ValueError("bad tenant id")
        conn = self.conn
        # ON CONFLICT DO NOTHING skips only rows already here (resume); OR IGNORE would also drop a row that breaks
        # NOT NULL without a word.
        conn.execute("BEGIN IMMEDIATE")
        try:
            if conn.execute("SELECT 1 FROM tenants WHERE id = ?", (t,)).fetchone() and not resume:
                raise ValueError("tenant %s is already here; run again with --resume to copy only what is missing" % t)
            conn.execute("INSERT INTO tenants (id, name, created_at, disabled_at) VALUES (?, ?, ?, ?) "
                         "ON CONFLICT DO NOTHING",
                         (t, tenant["name"], tenant["created_at"], tenant["disabled_at"]))
            for k in bundle["tokens"]:
                conn.execute("INSERT INTO tokens (id, tenant_id, kind, source_label, host, sha256, created_at, "
                             "revoked_at, last_used_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
                             (k["id"], t, k["kind"], k["source_label"], k["host"], k["sha256"], k["created_at"],
                              k["revoked_at"], k["last_used_at"]))
            for r in bundle["routes"]:
                conn.execute("INSERT INTO routes (tenant_id, sender, recipient, created_at) VALUES (?, ?, ?, ?) "
                             "ON CONFLICT DO NOTHING",
                             (t, r["sender"], r["recipient"], r["created_at"]))
            for e in bundle["envelopes"]:
                conn.execute(
                    "INSERT INTO envelopes (tenant_id, id, sender, recipient, kind, payload_sha256, meta, body, "
                    "answers, correlated, answers_envelope, state, created_at, fetched_at, done_at, event_id, error, "
                    "late_reply) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
                    (t, e["id"], e["sender"], e["recipient"], e["kind"], e["payload_sha256"], e["meta"], e["body"],
                     e["answers"], e["correlated"], e["answers_envelope"], e["state"], e["created_at"],
                     e["fetched_at"], e["done_at"], e["event_id"], e["error"], e["late_reply"] or 0))
            for q in bundle["questions"]:
                conn.execute("INSERT INTO questions (tenant_id, envelope_id, asker, recipient, question_id, "
                             "state, created_at) VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
                             (t, q["envelope_id"], q["asker"], q["recipient"], q["question_id"], q["state"],
                              q["created_at"]))
            for c in bundle["counters"]:
                conn.execute("INSERT INTO counters (tenant_id, employee, name, n) VALUES (?, ?, ?, ?) "
                             "ON CONFLICT DO NOTHING",
                             (t, c["employee"], c["name"], c["n"]))
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise

    def table_counts(self, tenant_id):
        self._known_tenant(tenant_id)
        out = {}
        for name, table in (("tokens", "tokens"), ("routes", "routes"), ("envelopes", "envelopes"),
                            ("questions", "questions"), ("counters", "counters")):
            out[name] = self.conn.execute("SELECT COUNT(*) FROM %s WHERE tenant_id = ?" % table,
                                          (tenant_id,)).fetchone()[0]
        return out

    def _forget_bodies(self):
        """Deleted bodies are zeroed in the main file (secure_delete); a checkpoint also drops old WAL frames."""
        try:
            self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        except Exception:
            pass

    def _known_tenant(self, tenant_id):
        if not TENANT_ID_RE.fullmatch(tenant_id or ""):
            raise ValueError("bad tenant id")
        if not self.conn.execute("SELECT 1 FROM tenants WHERE id = ?", (tenant_id,)).fetchone():
            raise ValueError("no such tenant")

    def tenant(self, tenant_id):
        return SqliteTenant(self, tenant_id)

    # ---- routes ---------------------------------------------------------------------------------
    def add_route(self, tenant_id, sender, recipient, both=False):
        for emp in (sender, recipient):
            if not EMPLOYEE_RE.fullmatch(emp or ""):
                raise ValueError("routes are between employee IDs (employee-<32 hex>); humans are not routed")
        self._known_tenant(tenant_id)
        pairs = [(sender, recipient)] + ([(recipient, sender)] if both else [])
        for a, b in pairs:
            self.conn.execute("INSERT OR IGNORE INTO routes (tenant_id, sender, recipient, created_at) "
                              "VALUES (?, ?, ?, ?)", (tenant_id, a, b, format_ts(tenancy._now())))

    def remove_route(self, tenant_id, sender, recipient):
        self._known_tenant(tenant_id)
        self.conn.execute("DELETE FROM routes WHERE tenant_id = ? AND sender = ? AND recipient = ?",
                          (tenant_id, sender, recipient))

    def routes(self, tenant_id):
        self._known_tenant(tenant_id)
        return [(r[0], r[1]) for r in self.conn.execute(
            "SELECT sender, recipient FROM routes WHERE tenant_id = ? ORDER BY sender, recipient", (tenant_id,))]


class SqliteTenant(TenantView):
    """One tenant's rows in the shared file. Built by SqliteStorage.tenant, or (operator CLI and tests) from a data
    directory, in which case it opens and owns its own storage."""

    def __init__(self, storage, tenant_id):
        if not TENANT_ID_RE.fullmatch(tenant_id or ""):
            raise ValueError("bad tenant id")
        owned = not isinstance(storage, SqliteStorage)
        if owned:
            storage = SqliteStorage(storage)
        self.storage = storage
        self.owned = owned
        self.tenant_id = tenant_id
        if not storage.conn.execute("SELECT 1 FROM tenants WHERE id = ?", (tenant_id,)).fetchone():
            self.close()
            raise LookupError("no such tenant")

    @property
    def conn(self):
        return self.storage.conn

    @property
    def path(self):
        return self.storage.path

    def close(self):
        if self.owned:
            self.storage.close()

    def _tx(self):
        self.conn.execute("BEGIN IMMEDIATE")

    def _commit(self):
        self.conn.execute("COMMIT")

    def _rollback(self):
        self.conn.execute("ROLLBACK")

    def pennant(self):
        return pennant.Queue(self.tenant_id, self._pennant_tx)

    @contextmanager
    def _pennant_tx(self, mailbox=None):
        with self.conn:
            self._tx()
            yield self.conn.execute

    def counter(self, employee, name):
        row = self.conn.execute("SELECT n FROM counters WHERE tenant_id = ? AND employee = ? AND name = ?",
                                (self.tenant_id, employee, name)).fetchone()
        return row[0] if row else 0

    def _count(self, employee, name):
        self.conn.execute("INSERT INTO counters (tenant_id, employee, name, n) VALUES (?, ?, ?, 1) "
                          "ON CONFLICT(tenant_id, employee, name) DO UPDATE SET n = n + 1",
                          (self.tenant_id, employee, name))

    def _forget_bodies(self):
        self.storage._forget_bodies()

    # ---- expiry and purge -------------------------------------------------------------------------
    def sweep(self, now, purge=False):
        """Expire unacked mail older than 7 days, once (body kept, Q3). With purge (the operator's `relay sweep
        --purge` only, never the request path, Q9): delete done rows older than the tenant's retention."""
        t = self.tenant_id
        purged = 0
        self._tx()
        try:
            expired = self.conn.execute(
                "UPDATE envelopes SET state = 'expired', done_at = ? "
                "WHERE tenant_id = ? AND state IN ('stored', 'leased') AND created_at <= ?",
                (format_ts(now), t, format_ts(now - core.EXPIRE_AFTER))).rowcount
            self.conn.execute("UPDATE questions SET state = 'expired' WHERE tenant_id = ? AND state = 'open' "
                              "AND created_at <= ?", (t, format_ts(now - core.KEEP_AFTER)))
            if purge:
                days = self.conn.execute("SELECT retention_days FROM tenants WHERE id = ?", (t,)).fetchone()[0]
                if days is not None:
                    purged = self.conn.execute(
                        "DELETE FROM envelopes WHERE tenant_id = ? AND state IN ('delivered', 'rejected', 'expired') "
                        "AND done_at <= ?", (t, format_ts(now - timedelta(days=days)))).rowcount
                    self.conn.execute("DELETE FROM questions WHERE tenant_id = ? AND envelope_id NOT IN "
                                      "(SELECT id FROM envelopes WHERE tenant_id = ?)", (t, t))
                # e7: a revoked token never takes from its bucket again.
                self.conn.execute("DELETE FROM rate_buckets WHERE token_id IN (SELECT id FROM tokens WHERE "
                                  "tenant_id = ? AND revoked_at IS NOT NULL)", (t,))
            self._commit()
        except BaseException:
            self._rollback()
            raise
        if purged:
            self._forget_bodies()
        return {"expired": expired, "purged": purged}

    # ---- send ---------------------------------------------------------------------------------
    def send(self, lines, label, now, mailbox_cap=core.MAILBOX_CAP):
        results = []
        self._tx()
        try:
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
                    results.append(self._send_one(env, label, now, mailbox_cap))
                except Reject as exc:
                    if exc.error == "id_conflict":
                        self._count(label, "id_conflict")
                    results.append({"id": env_id, "result": "rejected", "error": exc.error, "retry": exc.retry})
            self._commit()
        except BaseException:
            self._rollback()
            raise
        return {"results": results}

    def _routed(self, sender, recipient):
        return self.conn.execute("SELECT 1 FROM routes WHERE tenant_id = ? AND sender = ? AND recipient = ?",
                                 (self.tenant_id, sender, recipient)).fetchone() is not None

    def _question(self, envelope_id):
        return self.conn.execute("SELECT asker, recipient, question_id, state FROM questions WHERE tenant_id = ? "
                                 "AND envelope_id = ?", (self.tenant_id, envelope_id)).fetchone()

    def _send_one(self, env, label, now, mailbox_cap):
        t = self.tenant_id
        validate_envelope(env)
        if env["from"] != label:
            raise Reject("from_mismatch")
        if not EMPLOYEE_RE.fullmatch(env["to"]):
            raise Reject("bad_address")
        sha = hashlib.sha256(canonical(env).encode("utf-8")).hexdigest()
        row = self.conn.execute("SELECT payload_sha256, sender FROM envelopes WHERE tenant_id = ? AND id = ?",
                                (t, env["id"])).fetchone()
        if row is not None:
            if row[0] == sha and row[1] == label:
                return {"id": env["id"], "result": "duplicate"}
            raise Reject("id_conflict")
        if len(env["body"].encode("utf-8")) > core.MAX_BODY:
            raise Reject("body_too_large")
        if not self._routed(label, env["to"]):
            raise Reject("not_routed")
        waiting = self.conn.execute("SELECT COUNT(*) FROM envelopes WHERE tenant_id = ? AND recipient = ? AND state IN "
                                    "('stored', 'leased')", (t, env["to"])).fetchone()[0]
        if waiting >= mailbox_cap:
            raise Reject("mailbox_full", retry=True)
        answers, correlated, answers_envelope = correlate(env, self._question, self._routed)
        meta = {k: v for k, v in env.items() if k not in ("body", "answers")}
        self.conn.execute(
            "INSERT INTO envelopes (tenant_id, id, sender, recipient, kind, payload_sha256, meta, body, answers, "
            "correlated, answers_envelope, state, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'stored', ?)",
            (t, env["id"], label, env["to"], env["kind"], sha, canonical(meta), env["body"], answers, correlated,
             answers_envelope, format_ts(now)))
        if env["kind"] == "question":
            self.conn.execute(
                "INSERT INTO questions (tenant_id, envelope_id, asker, recipient, question_id, state, created_at) "
                "VALUES (?, ?, ?, ?, ?, 'open', ?)", (t, env["id"], label, env["to"], env["question_id"],
                                                     format_ts(now)))
        return {"id": env["id"], "result": "accepted"}

    # ---- inbox --------------------------------------------------------------------------------
    def inbox(self, label, limit, after_seq, now, lease_s=core.LEASE_S, holder=""):
        """Leased pickup (P0 r1 §3.1): this employee's stored envelopes and fetched ones whose lease has run out,
        oldest first; each returned one is leased to holder for lease_s seconds. Fetching is never an ack (L1)."""
        core.check_lease(lease_s)
        t = self.tenant_id
        stamp = format_ts(now)
        self._tx()
        try:
            rows = self.conn.execute(
                "SELECT seq, id, meta, body, answers FROM envelopes WHERE tenant_id = ? AND recipient = ? AND "
                "(state = 'stored' OR (state = 'leased' AND (lease_until IS NULL OR lease_until <= ?))) "
                "AND seq > ? ORDER BY seq LIMIT ?", (t, label, stamp, after_seq, limit + 1)).fetchall()
            page, more = rows[:limit], len(rows) > limit
            out = []
            until = format_ts(now + timedelta(seconds=lease_s))
            for seq, env_id, meta, body, answers in page:
                env = json.loads(meta)
                env["body"] = body
                if answers is not None:
                    env["answers"] = answers
                out.append(env)
                self.conn.execute("UPDATE envelopes SET state = 'leased', fetched_at = COALESCE(fetched_at, ?), "
                                  "lease_until = ?, lease_holder = ?, attempts = attempts + 1 "
                                  "WHERE tenant_id = ? AND seq = ?", (stamp, until, holder, t, seq))
            self._commit()
        except BaseException:
            self._rollback()
            raise
        return {"envelopes": out, "next_page": ("p%d" % page[-1][0]) if more else None}

    # ---- ack ----------------------------------------------------------------------------------
    def ack(self, items, label, now):
        t = self.tenant_id
        results = []
        self._tx()
        try:
            for item in items:
                item_id = item.get("id") if isinstance(item, dict) else None
                if not valid_ack(item):
                    results.append({"id": item_id if isinstance(item_id, str) else None, "result": "invalid"})
                    continue
                row = self.conn.execute("SELECT state, answers_envelope, kind FROM envelopes WHERE tenant_id = ? "
                                        "AND id = ? AND recipient = ?", (t, item["id"], label)).fetchone()
                if row is None or row[0] == "expired":
                    results.append({"id": item["id"], "result": "unknown"})
                    continue
                if row[0] in ("delivered", "rejected"):
                    results.append({"id": item["id"], "result": "ok"})
                    continue
                accepted = item["result"] in ("accepted", "duplicate")
                if accepted and not ack_event_ok(row[2], item):
                    # R4b: a hop is recorded on the asker's question, never an inbox event, so its ack has no
                    # event_id; a team step names one only with plain (team ask T2); every other ack names one.
                    results.append({"id": item["id"], "result": "invalid"})
                    continue
                if accepted:
                    # Vesper R4a L2: `plain` says the asker's home took the reply as a plain message (late or
                    # uncorrelated), so status must not report it correlated.
                    plain = bool(item.get("plain"))
                    self.conn.execute("UPDATE envelopes SET state = 'delivered', done_at = ?, event_id = ?, "
                                      "correlated = CASE WHEN ? AND correlated IS NOT NULL THEN 0 ELSE correlated END, "
                                      "late_reply = ? WHERE tenant_id = ? AND id = ?",
                                      (format_ts(now), item.get("event_id"), 1 if plain else 0,
                                       1 if item.get("late_reply") else 0, t, item["id"]))
                    closes = True
                else:
                    self.conn.execute("UPDATE envelopes SET state = 'rejected', done_at = ?, error = ?, "
                                      "late_reply = ? WHERE tenant_id = ? AND id = ?",
                                      (format_ts(now), item["error"], 1 if item.get("late_reply") else 0, t,
                                       item["id"]))
                    closes = bool(item.get("late_reply"))
                if closes and row[1] is not None:
                    self.conn.execute("UPDATE questions SET state = 'answered' WHERE tenant_id = ? AND envelope_id = ? "
                                      "AND asker = ? AND state = 'open'", (t, row[1], label))
                results.append({"id": item["id"], "result": "ok"})
            self._commit()
        except BaseException:
            self._rollback()
            raise
        return {"results": results}

    # ---- operator export --------------------------------------------------------------------------
    def export_metadata(self):
        """Routes, envelope metadata and questions, one dict per line, in that order. No body, ever (T8)."""
        t = self.tenant_id
        for sender, recipient, created_at in self.conn.execute(
                "SELECT sender, recipient, created_at FROM routes WHERE tenant_id = ? ORDER BY sender, recipient",
                (t,)):
            yield {"type": "route", "sender": sender, "recipient": recipient, "created_at": created_at}
        for row in self.conn.execute("SELECT %s FROM envelopes WHERE tenant_id = ? ORDER BY seq"
                                     % ", ".join(core.EXPORT_ENVELOPE_COLUMNS), (t,)):
            item = {"type": "envelope"}
            item.update(zip(core.EXPORT_ENVELOPE_COLUMNS, row))
            yield item
        for row in self.conn.execute("SELECT %s FROM questions WHERE tenant_id = ? ORDER BY created_at, envelope_id"
                                     % ", ".join(core.EXPORT_QUESTION_COLUMNS), (t,)):
            item = {"type": "question"}
            item.update(zip(core.EXPORT_QUESTION_COLUMNS, row))
            yield item

    # ---- status -------------------------------------------------------------------------------
    def status(self, ids, label):
        out = []
        for env_id in ids:
            row = self.conn.execute("SELECT state, event_id, error, correlated, recipient FROM envelopes "
                                    "WHERE tenant_id = ? AND id = ? AND sender = ?",
                                    (self.tenant_id, env_id, label)).fetchone()
            if row is None:
                out.append({"id": env_id, "state": "unknown"})
                continue
            # recipient (relay #9 L1): who the relay delivered to; the sender's own envelope, so nothing new leaks.
            item = {"id": env_id, "state": core.wire_state(row[0]), "recipient": row[4]}
            if row[1] is not None:
                item["event_id"] = row[1]
            if row[2] is not None:
                item["error"] = row[2]
            if row[3] is not None:
                item["correlated"] = bool(row[3])
            out.append(item)
        return {"statuses": out}
