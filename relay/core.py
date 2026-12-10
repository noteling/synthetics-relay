"""Backend-neutral relay rules: the envelope schema, the ack shape, the hop shape and question correlation.

Moved unchanged out of relay/store.py (P0 r1 §1) so every storage backend shares one copy and a company that writes
its own backend does not re-implement correlation. Nothing here touches a database.
"""
from __future__ import annotations

import json
import re
from datetime import timedelta

MESSAGE_RE = re.compile(r"^message-[0-9a-f]{32}$")
QUESTION_RE = re.compile(r"^question-[0-9a-f]{32}$")
EVENT_RE = re.compile(r"^event-[A-Za-z0-9_-]{1,64}$")
ERROR_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
TS_RE = re.compile(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{1,6})?Z$")
KINDS = ("message", "question", "hop", "team", "claim")
# Team ask T2 (Codex R-a, 12-10): a leg is a `message` with `team_ask` {project, ask}; kind `team` carries a step on a
# leg (answer/pass member -> asker, handled asker -> member). The asker's project log is the only truth; the relay
# checks shape only. Kinds acked without an inbox event: hop always, team unless a late answer was fed plain.
TEAM_STEPS = ("answer", "pass", "handled")
# Claim C2 (synthetic docs/request-claims.md): kind `claim` carries a "who's on it" claim to the coordinator home
# (step claim) and its answer back (granted, held_by). Keys and IDs only: the body is always empty. Acked without an
# inbox event, like a hop.
# C2b (Codex e3): scope `ask` carries a remote member's claim on its team-ask leg to the asker home, before the leg
# is fed: claim {project, ask}, answered granted, held_by {holder, until, state claimed} or final {state}.
CLAIM_SCOPES = ("request", "ask")
CLAIM_STEPS = ("claim", "granted", "held_by", "final")
ASK_FINAL_STATES = ("answered", "closed", "passed")
CLAIM_STATES = ("claimed", "followed_up")
KEY_RE = re.compile(r"^[0-9a-f]{64}$")
EMPLOYEE_RE = re.compile(r"^employee-[0-9a-f]{32}$")
NO_EVENT_KINDS = ("hop", "claim")
OPTIONAL_EVENT_KINDS = ("team",)
LEVELS = ("background", "normal", "urgent")
# N2: the one hop notice Synthetics' Store._queue_hop builds (question_id, hop, person, since, via).
HOPS = ("with-manager", "with-person", "answered-pending-relay")
HOP_FIELDS = ("question_id", "hop", "person", "since", "via")
MAX_BODY = 64 * 1024
MAX_TEXT = 200
EXPIRE_AFTER = timedelta(days=7)
KEEP_AFTER = timedelta(days=30)
MAILBOX_CAP = 1000
# Leased pickup (P0 r1 §3.1, Q2): a picked-up message is not handed out again for this long unless acked.
LEASE_S = 60
MAX_LEASE_S = 3600
# Retention (§6, Q4): days after a message is done before the operator's purge may delete it; None keeps it.
MAX_RETENTION_DAYS = 36500


# d3: the database says leased and delivered (P0 r1 §2); /v1/status keeps the v1 wire names, which clients match.
WIRE_STATES = {"leased": "fetched", "delivered": "acked"}


def wire_state(state):
    return WIRE_STATES.get(state, state)


def check_lease(lease_s):
    if isinstance(lease_s, bool) or not isinstance(lease_s, int) or not 1 <= lease_s <= MAX_LEASE_S:
        raise ValueError("lease must be 1-%d seconds" % MAX_LEASE_S)
    return lease_s


def check_retention(days):
    if days is None:
        return None
    if isinstance(days, bool) or not isinstance(days, int) or not 1 <= days <= MAX_RETENTION_DAYS:
        raise ValueError("retention must be 1-%d days, or keep" % MAX_RETENTION_DAYS)
    return days


def rate_level(level, last, now, rate, burst):
    """One token-bucket step (as telemetry): -> (new level, wait seconds; 0 = allowed)."""
    if level is None:
        level, last = float(burst), now
    level = min(float(burst), level + max(0.0, (now - last).total_seconds()) * rate)
    if level < 1.0:
        return level, max(1, int((1.0 - level) / rate + 0.999))
    return level - 1.0, 0

# The operator's export-metadata reads these columns only: never body, meta (thread, project, hop...) or answers.
EXPORT_ENVELOPE_COLUMNS = ("id", "sender", "recipient", "kind", "state", "payload_sha256", "created_at", "fetched_at",
                           "done_at", "event_id", "error", "correlated", "late_reply")
EXPORT_QUESTION_COLUMNS = ("envelope_id", "asker", "recipient", "question_id", "state", "created_at")

REQUIRED = ("v", "id", "from", "to", "kind", "sent_at", "body")
OPTIONAL = ("thread", "in_reply_to", "question_id", "answers", "recipient_work_id", "project", "level", "hop",
            "team_ask", "claim")
ACK_FIELDS = ("id", "result", "event_id", "error", "late_reply", "plain")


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
    if "team_ask" in env or env["kind"] == "team":
        if env["kind"] not in ("message", "team") or not valid_team_ask(env.get("team_ask"), env["kind"]):
            raise Reject("bad_team_ask")
        if env["kind"] == "team" and any(k in env for k in ("in_reply_to", "answers")):
            raise Reject("bad_field")
    if "claim" in env or env["kind"] == "claim":
        if env["kind"] != "claim" or env["body"] != "" or not valid_claim(env.get("claim")):
            raise Reject("bad_claim")
        if any(k in env for k in ("in_reply_to", "answers", "thread", "project")):
            raise Reject("bad_field")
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


def valid_team_ask(value, kind):
    """Closed shapes. On a leg (kind message): {project, ask}. On kind team: {step, project, ask, leg}, leg = the leg's
    envelope id. project and ask are short nonempty text."""
    if not isinstance(value, dict):
        return False
    fields = ("project", "ask") if kind == "message" else ("step", "project", "ask", "leg")
    if set(value) != set(fields):
        return False
    for key in ("project", "ask"):
        if not isinstance(value[key], str) or not value[key].strip() or len(value[key]) > MAX_TEXT:
            return False
    if kind == "team":
        if value["step"] not in TEAM_STEPS:
            return False
        if not isinstance(value["leg"], str) or not MESSAGE_RE.fullmatch(value["leg"]):
            return False
    return True


def valid_claim(value):
    """Closed shapes, all with {scope, step, ref}. Scope request: ref = the claimant's outbox message id, so the answer
    finds its row; claim: k1 and/or k2 (sha256 hex) and at; granted: nothing more; held_by: holder, until, state.
    Scope ask (C2b): ref = the leg's envelope id; claim: project and ask; granted: nothing more; held_by: holder,
    until, state claimed; final: state answered|closed|passed."""
    if not isinstance(value, dict):
        return False
    if value.get("scope") not in CLAIM_SCOPES or value.get("step") not in CLAIM_STEPS:
        return False
    if not isinstance(value.get("ref"), str) or not MESSAGE_RE.fullmatch(value["ref"]):
        return False
    step, rest = value["step"], set(value) - {"scope", "step", "ref"}
    if value["scope"] == "ask":
        if step == "claim":
            return rest == {"project", "ask"} and all(
                isinstance(value[k], str) and value[k].strip() and len(value[k]) <= MAX_TEXT for k in rest)
        if step == "final":
            return rest == {"state"} and value["state"] in ASK_FINAL_STATES
        if step == "held_by" and value.get("state") != "claimed":
            return False
    elif step == "final":
        return False
    if step == "claim":
        keys = rest & {"k1", "k2"}
        if not keys or rest != keys | {"at"}:
            return False
        if any(not isinstance(value[k], str) or not KEY_RE.fullmatch(value[k]) for k in keys):
            return False
        return isinstance(value["at"], str) and bool(TS_RE.fullmatch(value["at"]))
    if step == "granted":
        return not rest
    if rest != {"holder", "until", "state"}:
        return False
    return (isinstance(value["holder"], str) and bool(EMPLOYEE_RE.fullmatch(value["holder"]))
            and isinstance(value["until"], str) and bool(TS_RE.fullmatch(value["until"]))
            and value["state"] in CLAIM_STATES)


def ack_event_ok(kind, item):
    """R4b + team ask T2: an accepted ack names the recipient's event for a message or question, never for a hop; for
    kind team only when a late answer was fed as a plain message (then with plain). plain never on a hop."""
    has_event = "event_id" in item
    if kind in NO_EVENT_KINDS:
        return not has_event and "plain" not in item
    if kind in OPTIONAL_EVENT_KINDS:
        return has_event == ("plain" in item)
    return has_event


def correlate(env, question, routed):
    """F1: (answers, correlated, question envelope). The client's `answers` (or a matching in_reply_to) is only a
    hint naming the question envelope; the server sets its own recorded question_id when (1) from is the
    question's recipient, (2) to is its asker, (3) a route recipient -> asker exists, (4) the question is open.
    Else stripped. N3: when `answers` is present it is the only hint tried, even if it names no question and
    in_reply_to does; in_reply_to is used only when `answers` is absent. N1: the envelope is kept so the ack
    closes that question envelope only.

    The backend supplies the two lookups, both already limited to the caller's tenant:
    question(envelope_id) -> (asker, recipient, question_id, state) or None; routed(sender, recipient) -> bool."""
    hint = env.get("answers")
    row = None
    if hint is not None:
        row = question(hint)
    elif env.get("in_reply_to"):
        hint = env["in_reply_to"]
        row = question(hint)
        if row is None:
            return None, None, None
    else:
        return None, None, None
    if row is None or env["kind"] == "question":
        return None, 0, None
    asker, recipient, question_id, state = row
    if env["from"] == recipient and env["to"] == asker and routed(recipient, asker) and state == "open":
        return question_id, 1, hint
    return None, 0, None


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
