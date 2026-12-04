"""Storage: control.sqlite3 (tenants, tokens; relay/tenancy.py) and one tenants/<id>.sqlite3 per tenant holding
routes, envelopes and the server-held question correlation table (P0-r3.1 §1-§3).

Envelope states: stored -> fetched -> acked | rejected, or stored/fetched -> expired after 7 days. The body is
deleted on ack, reject and expiry; the payload hash and metadata are kept 30 days after that, then purged.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
from datetime import timedelta

from . import tenancy
from .tenancy import EMPLOYEE_RE, TENANT_ID_RE, _connect, format_ts

MESSAGE_RE = re.compile(r"^message-[0-9a-f]{32}$")
QUESTION_RE = re.compile(r"^question-[0-9a-f]{32}$")
EVENT_RE = re.compile(r"^event-[A-Za-z0-9_-]{1,64}$")
ERROR_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
TS_RE = re.compile(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{1,6})?Z$")
KINDS = ("message", "question", "hop")
LEVELS = ("background", "normal", "urgent")
# N2: the one hop notice Synthetics' Store._queue_hop builds (question_id, hop, person, since, via).
HOPS = ("with-manager", "with-person", "answered-pending-relay")
HOP_FIELDS = ("question_id", "hop", "person", "since", "via")
MAX_BODY = 64 * 1024
MAX_TEXT = 200
EXPIRE_AFTER = timedelta(days=7)
KEEP_AFTER = timedelta(days=30)
MAILBOX_CAP = 1000

# The operator's export-metadata reads these columns only: never body, meta (thread, project, hop...) or answers.
EXPORT_ENVELOPE_COLUMNS = ("id", "sender", "recipient", "kind", "state", "payload_sha256", "created_at", "fetched_at",
                           "done_at", "event_id", "error", "correlated", "late_reply")
EXPORT_QUESTION_COLUMNS = ("envelope_id", "asker", "recipient", "question_id", "state", "created_at")

REQUIRED = ("v", "id", "from", "to", "kind", "sent_at", "body")
OPTIONAL = ("thread", "in_reply_to", "question_id", "answers", "recipient_work_id", "project", "level", "hop")

TENANT_SCHEMA = """
CREATE TABLE IF NOT EXISTS routes (
  sender TEXT NOT NULL, recipient TEXT NOT NULL, created_at TEXT NOT NULL, PRIMARY KEY (sender, recipient));
CREATE TABLE IF NOT EXISTS envelopes (
  seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE, sender TEXT NOT NULL, recipient TEXT NOT NULL,
  kind TEXT NOT NULL, payload_sha256 TEXT NOT NULL, meta TEXT NOT NULL, body TEXT, answers TEXT, correlated INTEGER,
  answers_envelope TEXT,
  state TEXT NOT NULL, created_at TEXT NOT NULL, fetched_at TEXT, done_at TEXT, event_id TEXT, error TEXT,
  late_reply INTEGER NOT NULL DEFAULT 0);
CREATE INDEX IF NOT EXISTS envelopes_inbox ON envelopes(recipient, state, seq);
CREATE INDEX IF NOT EXISTS envelopes_state ON envelopes(state, created_at);
CREATE TABLE IF NOT EXISTS questions (
  envelope_id TEXT PRIMARY KEY, asker TEXT NOT NULL, recipient TEXT NOT NULL, question_id TEXT NOT NULL,
  state TEXT NOT NULL, created_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS counters (
  employee TEXT NOT NULL, name TEXT NOT NULL, n INTEGER NOT NULL, PRIMARY KEY (employee, name));
"""


class Reject(Exception):
    def __init__(self, error, retry=False):
        Exception.__init__(self, error)
        self.error = error
        self.retry = retry


def canonical(env):
    return json.dumps(env, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def validate_envelope(env):
    """Closed schema, v1. Raises Reject (never retryable)."""
    if not isinstance(env, dict):
        raise Reject("not_an_object")
    for key in env:
        if key not in REQUIRED and key not in OPTIONAL:
            raise Reject("unknown_field")
    for key in REQUIRED:
        if key not in env:
            raise Reject("missing_field")
    if env["v"] != 1 or isinstance(env["v"], bool):
        raise Reject("bad_version")
    if not isinstance(env["id"], str) or not MESSAGE_RE.fullmatch(env["id"]):
        raise Reject("bad_id")
    if env["kind"] not in KINDS:
        raise Reject("unsupported_kind")
    for key in ("from", "to", "body"):
        if not isinstance(env[key], str):
            raise Reject("bad_field")
    if not isinstance(env["sent_at"], str) or not TS_RE.fullmatch(env["sent_at"]):
        raise Reject("bad_field")
    for key in ("thread", "in_reply_to", "answers", "recipient_work_id", "project"):
        if key in env and (not isinstance(env[key], str) or not env[key] or len(env[key]) > MAX_TEXT):
            raise Reject("bad_field")
    if "level" in env and env["level"] not in LEVELS:
        raise Reject("bad_field")
    if "hop" in env and env["kind"] != "hop":
        raise Reject("bad_field")
    if env["kind"] == "hop" and not valid_hop(env.get("hop")):
        raise Reject("bad_hop")
    if env["kind"] == "question":
        if not isinstance(env.get("question_id"), str) or not QUESTION_RE.fullmatch(env["question_id"]):
            raise Reject("bad_question_id")
    elif "question_id" in env:
        raise Reject("bad_field")


def valid_hop(hop):
    """N2: closed shape. question_id and via are question IDs, hop one of HOPS, since a UTC timestamp; person is a
    short name required for with-person and only for it (null or left out otherwise)."""
    if not isinstance(hop, dict) or any(k not in HOP_FIELDS for k in hop):
        return False
    for key in ("question_id", "via"):
        if not isinstance(hop.get(key), str) or not QUESTION_RE.fullmatch(hop[key]):
            return False
    if hop.get("hop") not in HOPS:
        return False
    if not isinstance(hop.get("since"), str) or not TS_RE.fullmatch(hop["since"]):
        return False
    person = hop.get("person")
    if hop["hop"] == "with-person":
        return isinstance(person, str) and 0 < len(person) <= MAX_TEXT
    return person is None


class Control(tenancy.Control):
    """Vendored tenancy plus the relay's per-tenant routes (fail closed: no route, no delivery)."""

    def _tenant(self, tenant_id):
        if not self.conn.execute("SELECT 1 FROM tenants WHERE id = ?", (tenant_id,)).fetchone():
            raise ValueError("no such tenant")
        return TenantStore(self.data_dir, tenant_id)

    def add_route(self, tenant_id, sender, recipient, both=False):
        for emp in (sender, recipient):
            if not EMPLOYEE_RE.fullmatch(emp or ""):
                raise ValueError("routes are between employee IDs (employee-<32 hex>); humans are not routed")
        store = self._tenant(tenant_id)
        try:
            pairs = [(sender, recipient)] + ([(recipient, sender)] if both else [])
            for a, b in pairs:
                store.conn.execute("INSERT OR IGNORE INTO routes (sender, recipient, created_at) VALUES (?, ?, ?)",
                                   (a, b, format_ts(tenancy._now())))
        finally:
            store.close()

    def remove_route(self, tenant_id, sender, recipient):
        store = self._tenant(tenant_id)
        try:
            store.conn.execute("DELETE FROM routes WHERE sender = ? AND recipient = ?", (sender, recipient))
        finally:
            store.close()

    def routes(self, tenant_id):
        store = self._tenant(tenant_id)
        try:
            return [(r[0], r[1]) for r in store.conn.execute(
                "SELECT sender, recipient FROM routes ORDER BY sender, recipient")]
        finally:
            store.close()


class TenantStore(object):
    """One tenant's file. The only object that holds a connection to it."""

    def __init__(self, data_dir, tenant_id, create=False):
        if not TENANT_ID_RE.fullmatch(tenant_id or ""):
            raise ValueError("bad tenant id")
        self.tenant_id = tenant_id
        self.data_dir = data_dir
        self.path = os.path.join(data_dir, "tenants", tenant_id + ".sqlite3")
        if not create and not os.path.exists(self.path):
            raise LookupError("tenant file missing")
        self.conn = _connect(self.path)
        try:
            self.conn.execute("PRAGMA secure_delete=ON")
            if create:
                self.conn.executescript(TENANT_SCHEMA)
                os.chmod(self.path, 0o600)
            self._upgrade()
        except BaseException:
            self.conn.close()  # Vesper R1 n5: the caller gets no object to close
            raise

    def _upgrade(self):
        """Vesper M1 (PR #4): files from #1-#3 lack envelopes.answers_envelope. Add it, and backfill it for correlated
        replies still waiting (stored/fetched): the open question envelope with the reply's recorded question_id
        whose asker is the reply's recipient and whose recipient is its sender, oldest first. Before #4 an ack closed
        every open question with that (question_id, asker); after the upgrade it closes the backfilled one only (N1).
        Checked again under BEGIN IMMEDIATE so two processes opening the file at once add the column once."""
        if self._has_answers_envelope():
            return
        self._tx()
        try:
            if not self._has_answers_envelope():
                self.conn.execute("ALTER TABLE envelopes ADD COLUMN answers_envelope TEXT")
                self.conn.execute(
                    "UPDATE envelopes SET answers_envelope = (SELECT q.envelope_id FROM questions q "
                    "WHERE q.question_id = envelopes.answers AND q.asker = envelopes.recipient "
                    "AND q.recipient = envelopes.sender AND q.state = 'open' ORDER BY q.created_at, q.envelope_id "
                    "LIMIT 1) WHERE correlated = 1 AND answers IS NOT NULL AND state IN ('stored', 'fetched')")
            self._commit()
        except BaseException:
            self._rollback()
            raise

    def _has_answers_envelope(self):
        return any(r[1] == "answers_envelope" for r in self.conn.execute("PRAGMA table_info(envelopes)"))

    def close(self):
        self.conn.close()

    def _tx(self):
        self.conn.execute("BEGIN IMMEDIATE")

    def _commit(self):
        self.conn.execute("COMMIT")

    def _rollback(self):
        self.conn.execute("ROLLBACK")

    def counter(self, employee, name):
        row = self.conn.execute("SELECT n FROM counters WHERE employee = ? AND name = ?", (employee, name)).fetchone()
        return row[0] if row else 0

    def _count(self, employee, name):
        self.conn.execute("INSERT INTO counters (employee, name, n) VALUES (?, ?, 1) "
                          "ON CONFLICT(employee, name) DO UPDATE SET n = n + 1", (employee, name))

    def _forget_bodies(self):
        """Deleted bodies are zeroed in the main file (secure_delete); a checkpoint also drops old WAL frames."""
        try:
            self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        except Exception:
            pass

    # ---- expiry -------------------------------------------------------------------------------
    def sweep(self, now):
        """Expire unacked mail older than 7 days (body deleted); purge metadata 30 days after it was done."""
        expire_before = format_ts(now - EXPIRE_AFTER)
        purge_before = format_ts(now - KEEP_AFTER)
        self._tx()
        try:
            cur = self.conn.execute(
                "UPDATE envelopes SET state = 'expired', body = NULL, done_at = ? "
                "WHERE state IN ('stored', 'fetched') AND created_at <= ?", (format_ts(now), expire_before))
            expired = cur.rowcount
            purged = self.conn.execute("DELETE FROM envelopes WHERE done_at IS NOT NULL AND done_at <= ?",
                                       (purge_before,)).rowcount
            self.conn.execute("UPDATE questions SET state = 'expired' WHERE state = 'open' AND created_at <= ?",
                              (purge_before,))
            self.conn.execute("DELETE FROM questions WHERE created_at <= ? AND envelope_id NOT IN "
                              "(SELECT id FROM envelopes)", (purge_before,))
            self._commit()
        except BaseException:
            self._rollback()
            raise
        if expired:
            self._forget_bodies()
        return {"expired": expired, "purged": purged}

    # ---- send ---------------------------------------------------------------------------------
    def send(self, lines, label, now, mailbox_cap=MAILBOX_CAP):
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

    def _send_one(self, env, label, now, mailbox_cap):
        validate_envelope(env)
        if env["from"] != label:
            raise Reject("from_mismatch")
        if not EMPLOYEE_RE.fullmatch(env["to"]):
            raise Reject("bad_address")
        sha = hashlib.sha256(canonical(env).encode("utf-8")).hexdigest()
        row = self.conn.execute("SELECT payload_sha256, sender FROM envelopes WHERE id = ?", (env["id"],)).fetchone()
        if row is not None:
            if row[0] == sha and row[1] == label:
                return {"id": env["id"], "result": "duplicate"}
            raise Reject("id_conflict")
        if len(env["body"].encode("utf-8")) > MAX_BODY:
            raise Reject("body_too_large")
        if not self.conn.execute("SELECT 1 FROM routes WHERE sender = ? AND recipient = ?",
                                 (label, env["to"])).fetchone():
            raise Reject("not_routed")
        waiting = self.conn.execute("SELECT COUNT(*) FROM envelopes WHERE recipient = ? AND state IN "
                                    "('stored', 'fetched')", (env["to"],)).fetchone()[0]
        if waiting >= mailbox_cap:
            raise Reject("mailbox_full", retry=True)
        answers, correlated, answers_envelope = self._correlate(env)
        meta = {k: v for k, v in env.items() if k not in ("body", "answers")}
        self.conn.execute(
            "INSERT INTO envelopes (id, sender, recipient, kind, payload_sha256, meta, body, answers, correlated, "
            "answers_envelope, state, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'stored', ?)",
            (env["id"], label, env["to"], env["kind"], sha, canonical(meta), env["body"], answers, correlated,
             answers_envelope, format_ts(now)))
        if env["kind"] == "question":
            self.conn.execute(
                "INSERT INTO questions (envelope_id, asker, recipient, question_id, state, created_at) "
                "VALUES (?, ?, ?, ?, 'open', ?)", (env["id"], label, env["to"], env["question_id"], format_ts(now)))
        return {"id": env["id"], "result": "accepted"}

    def _correlate(self, env):
        """F1: (answers, correlated, question envelope). The client's `answers` (or a matching in_reply_to) is only a
        hint naming the question envelope; the server sets its own recorded question_id when (1) from is the
        question's recipient, (2) to is its asker, (3) a route recipient -> asker exists, (4) the question is open.
        Else stripped. N3: when `answers` is present it is the only hint tried, even if it names no question and
        in_reply_to does; in_reply_to is used only when `answers` is absent. N1: the envelope is kept so the ack
        closes that question envelope only."""
        hint = env.get("answers")
        row = None
        if hint is not None:
            row = self.conn.execute("SELECT asker, recipient, question_id, state FROM questions WHERE envelope_id = ?",
                                    (hint,)).fetchone()
        elif env.get("in_reply_to"):
            hint = env["in_reply_to"]
            row = self.conn.execute("SELECT asker, recipient, question_id, state FROM questions WHERE envelope_id = ?",
                                    (hint,)).fetchone()
            if row is None:
                return None, None, None
        else:
            return None, None, None
        if row is None or env["kind"] == "question":
            return None, 0, None
        asker, recipient, question_id, state = row
        routed = self.conn.execute("SELECT 1 FROM routes WHERE sender = ? AND recipient = ?",
                                   (recipient, asker)).fetchone()
        if env["from"] == recipient and env["to"] == asker and routed and state == "open":
            return question_id, 1, hint
        return None, 0, None

    # ---- inbox --------------------------------------------------------------------------------
    def inbox(self, label, limit, after_seq, now):
        """All unacked envelopes for this employee, oldest first. Fetching is never an ack (L1)."""
        self._tx()
        try:
            rows = self.conn.execute(
                "SELECT seq, id, meta, body, answers FROM envelopes WHERE recipient = ? AND state IN "
                "('stored', 'fetched') AND seq > ? ORDER BY seq LIMIT ?", (label, after_seq, limit + 1)).fetchall()
            page, more = rows[:limit], len(rows) > limit
            out = []
            for seq, env_id, meta, body, answers in page:
                env = json.loads(meta)
                env["body"] = body
                if answers is not None:
                    env["answers"] = answers
                out.append(env)
                self.conn.execute("UPDATE envelopes SET state = 'fetched', fetched_at = COALESCE(fetched_at, ?) "
                                  "WHERE id = ? AND state = 'stored'", (format_ts(now), env_id))
            self._commit()
        except BaseException:
            self._rollback()
            raise
        return {"envelopes": out, "next_page": ("p%d" % page[-1][0]) if more else None}

    # ---- ack ----------------------------------------------------------------------------------
    def ack(self, items, label, now):
        results = []
        forgot = False
        self._tx()
        try:
            for item in items:
                item_id = item.get("id") if isinstance(item, dict) else None
                if not valid_ack(item):
                    results.append({"id": item_id if isinstance(item_id, str) else None, "result": "invalid"})
                    continue
                row = self.conn.execute("SELECT state, answers_envelope, kind FROM envelopes WHERE id = ? AND "
                                        "recipient = ?", (item["id"], label)).fetchone()
                if row is None or row[0] == "expired":
                    results.append({"id": item["id"], "result": "unknown"})
                    continue
                if row[0] in ("acked", "rejected"):
                    results.append({"id": item["id"], "result": "ok"})
                    continue
                accepted = item["result"] in ("accepted", "duplicate")
                if accepted and (row[2] == "hop") != ("event_id" not in item) or (row[2] == "hop" and "plain" in item):
                    # R4b: a hop is recorded on the asker's question, never an inbox event, so its ack has no
                    # event_id; every other accepted ack names the recipient's event.
                    results.append({"id": item["id"], "result": "invalid"})
                    continue
                if accepted:
                    # Vesper R4a L2: `plain` says the asker's home took the reply as a plain message (late or
                    # uncorrelated), so status must not report it correlated.
                    plain = bool(item.get("plain"))
                    self.conn.execute("UPDATE envelopes SET state = 'acked', body = NULL, done_at = ?, event_id = ?, "
                                      "correlated = CASE WHEN ? AND correlated IS NOT NULL THEN 0 ELSE correlated END, "
                                      "late_reply = ? WHERE id = ?",
                                      (format_ts(now), item.get("event_id"), 1 if plain else 0,
                                       1 if item.get("late_reply") else 0, item["id"]))
                    closes = True
                else:
                    self.conn.execute("UPDATE envelopes SET state = 'rejected', body = NULL, done_at = ?, error = ?, "
                                      "late_reply = ? WHERE id = ?",
                                      (format_ts(now), item["error"], 1 if item.get("late_reply") else 0, item["id"]))
                    closes = bool(item.get("late_reply"))
                if closes and row[1] is not None:
                    self.conn.execute("UPDATE questions SET state = 'answered' WHERE envelope_id = ? AND asker = ? "
                                      "AND state = 'open'", (row[1], label))
                forgot = True
                results.append({"id": item["id"], "result": "ok"})
            self._commit()
        except BaseException:
            self._rollback()
            raise
        if forgot:
            self._forget_bodies()
        return {"results": results}

    # ---- operator export --------------------------------------------------------------------------
    def export_metadata(self):
        """Routes, envelope metadata and questions, one dict per line, in that order. No body, ever (T8)."""
        for sender, recipient, created_at in self.conn.execute(
                "SELECT sender, recipient, created_at FROM routes ORDER BY sender, recipient"):
            yield {"type": "route", "sender": sender, "recipient": recipient, "created_at": created_at}
        for row in self.conn.execute("SELECT %s FROM envelopes ORDER BY seq" % ", ".join(EXPORT_ENVELOPE_COLUMNS)):
            item = {"type": "envelope"}
            item.update(zip(EXPORT_ENVELOPE_COLUMNS, row))
            yield item
        for row in self.conn.execute("SELECT %s FROM questions ORDER BY created_at, envelope_id"
                                     % ", ".join(EXPORT_QUESTION_COLUMNS)):
            item = {"type": "question"}
            item.update(zip(EXPORT_QUESTION_COLUMNS, row))
            yield item

    # ---- status -------------------------------------------------------------------------------
    def status(self, ids, label):
        out = []
        for env_id in ids:
            row = self.conn.execute("SELECT state, event_id, error, correlated, recipient FROM envelopes WHERE id = ? "
                                    "AND sender = ?", (env_id, label)).fetchone()
            if row is None:
                out.append({"id": env_id, "state": "unknown"})
                continue
            # recipient (relay #9 L1): who the relay delivered to; the sender's own envelope, so nothing new leaks.
            item = {"id": env_id, "state": row[0], "recipient": row[4]}
            if row[1] is not None:
                item["event_id"] = row[1]
            if row[2] is not None:
                item["error"] = row[2]
            if row[3] is not None:
                item["correlated"] = bool(row[3])
            out.append(item)
        return {"statuses": out}


ACK_FIELDS = ("id", "result", "event_id", "error", "late_reply", "plain")


def valid_ack(item):
    """Shape only. accepted/duplicate: event_id (absent for a hop, checked in ack), `plain: true` when the reply was
    fed as a plain message, `late_reply` only with plain. rejected: an error code and `late_reply`."""
    if not isinstance(item, dict) or any(k not in ACK_FIELDS for k in item):
        return False
    if not isinstance(item.get("id"), str) or not MESSAGE_RE.fullmatch(item["id"]):
        return False
    if "late_reply" in item and not isinstance(item["late_reply"], bool):
        return False
    if "plain" in item and item["plain"] is not True:
        return False
    if item.get("result") in ("accepted", "duplicate"):
        if "event_id" in item and not (isinstance(item["event_id"], str) and EVENT_RE.fullmatch(item["event_id"])):
            return False
        return "error" not in item and ("late_reply" not in item or "plain" in item)
    if item.get("result") == "rejected":
        return isinstance(item.get("error"), str) and bool(ERROR_RE.fullmatch(item["error"])) \
            and "event_id" not in item and "plain" not in item
    return False
