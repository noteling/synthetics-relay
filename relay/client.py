"""relay-client (P0-r3.1 §3), slices R4a and R4b: outbound, inbound feed, question correlation, reconcile, lease
expiry, hop notices, alias-addressed rows and the recipient pin on inbound.

One process per host. It talks to each local home only through the Synthetics channel contract (`python -m synthetics
--home H channel ...`, never Store) and to the relay only over its HTTP API.

Invariants kept here (§3):
  (a) envelope id = the sender's message_id, fed as external_id with a per-tenant source `relay:<tenant>`, so a
      redelivered envelope is a duplicate in the recipient home;
  (b) a pending row whose sender is not the home's pinned identity is acked failed (not retryable) before any
      network call;
  (c) an inbox envelope whose `to` is not the home's pinned identity is acked rejected `wrong_recipient` and never
      fed;
  (d) a reply carries `answers` only as a hint; the inbound side feeds `question_id` only from the server's own
      value, so no client can make a reply correlated.

Config (JSON): {"server": URL, "tenant": TENANT_ID, "state": PATH,
                "synthetics": [argv...] (default [python3, -m, synthetics]), "pythonpath": PATH or null,
                "aliases": {NAME: EMPLOYEE_ID} (optional),
                "remote_members": [EMPLOYEE_ID, ...] (optional; team ask T2: the members this client routes to other
                                  hosts, and the only ones it sends a home's team ask to),
                "claims_via": EMPLOYEE_ID (optional; claim C2: the company's claims coordinator. Unset: no claim
                              hop, each host's own gate only),
                "claim_wait_seconds": N (optional, 60-86400, default 600: a held follow-up is released
                                      claim_unconfirmed when the coordinator has not answered by then),
                "homes": [{"home": PATH, "employee_id": ID, "key_file": PATH, "token_file": PATH}]}
Token and key files are read at start and never put in argv or logs.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from urllib import error as urlerror
from urllib import parse as urlparse
from urllib import request as urlrequest

EMPLOYEE_RE = re.compile(r"employee-[0-9a-f]{32}")   # always fullmatch: re.match with $ accepts a trailing "\n"
CLAIM_WAIT = 600   # claim C2 (c5): seconds a held follow-up waits for the coordinator before it is released
LEG_CLAIM_RETRY = 120   # C2b: a held_by leg claim is asked again after this long, or at the holder's lease end
ERROR_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
LOCAL_HOSTS = ("127.0.0.1", "localhost", "::1")
BATCH = 50
LEASE = timedelta(seconds=600)          # the channel's claim lease (contract §4)
LEASE_MARGIN = timedelta(seconds=60)    # ack uncertain this long before the lease ends
HINT_KEEP = timedelta(days=7)           # the relay expires unacked questions after 7 days; older hints are useless


def utcnow():
    return datetime.now(timezone.utc)


def iso(moment):
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def parse_ts(text):
    return datetime.fromisoformat(text[:-1] + "+00:00" if text.endswith("Z") else text)


class ConfigError(Exception):
    pass


class TransportDown(Exception):
    """The relay could not be reached or answered 5xx/429. `reached` is True when the request may have arrived."""

    def __init__(self, message, reached):
        Exception.__init__(self, message)
        self.reached = reached


# ---- transport ------------------------------------------------------------------------------------------------

class HttpTransport(object):
    """HTTPS to the relay. Plain http only to a loopback host (local testing)."""

    def __init__(self, base_url, timeout=30):
        parts = urlparse.urlsplit(base_url)
        if parts.scheme != "https" and not (parts.scheme == "http" and parts.hostname in LOCAL_HOSTS):
            raise ConfigError("server must be an https URL (http only for a loopback host)")
        self.base = base_url.rstrip("/")
        self.timeout = timeout

    def request(self, method, path, token, query="", lines=None):
        url = self.base + path + ("?" + query if query else "")
        data = None
        headers = {"Authorization": "Bearer " + token}
        if lines is not None:
            data = "".join(json.dumps(item, sort_keys=True) + "\n" for item in lines).encode("utf-8")
            headers["Content-Type"] = "application/x-ndjson"
        req = urlrequest.Request(url, data=data, method=method, headers=headers)
        try:
            with urlrequest.urlopen(req, timeout=self.timeout) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8") or "null")
        except urlerror.HTTPError as exc:
            if exc.code >= 500 or exc.code == 429:
                raise TransportDown("relay answered %d" % exc.code, reached=True)
            try:
                return exc.code, json.loads(exc.read().decode("utf-8") or "null")
            except ValueError:
                return exc.code, None
        except (urlerror.URLError, OSError) as exc:
            # A refused connection never reached the server; a timeout or reset may have.
            reached = not isinstance(getattr(exc, "reason", exc), ConnectionRefusedError)
            raise TransportDown(str(exc), reached=reached)


# ---- channel contract -----------------------------------------------------------------------------------------

class Channel(object):
    """One local home through `synthetics channel` (subprocess). Never imports Synthetics."""

    def __init__(self, home, key_file, argv=None, pythonpath=None):
        self.home, self.key_file = home, key_file
        self.argv = list(argv or [sys.executable, "-m", "synthetics"])
        # SYNTHETICS_SESSION_RUN is kept: run inside an employee session, the channel refuses (in_session).
        self.env = dict(os.environ)
        self.timeout = 120
        if pythonpath:
            self.env["PYTHONPATH"] = pythonpath

    def call(self, command, *args, lines=None, keyed=True):
        argv = self.argv + ["--home", self.home, "channel", command] + list(args)
        if keyed:
            argv += ["--key-file", self.key_file]
        stdin = "".join(json.dumps(item) + "\n" for item in lines) if lines is not None else None
        try:
            out = subprocess.run(argv, input=stdin, capture_output=True, text=True, env=self.env,
                                 timeout=self.timeout)
        except subprocess.TimeoutExpired:
            raise ConfigError("channel %s timed out after %ss" % (command, self.timeout))
        rows = []
        # Only "\n" ends a line: the channel writes ensure_ascii=False, so U+2028/U+2029/U+0085 can sit inside a
        # JSON string, and str.splitlines() would split there.
        for text in out.stdout.split("\n"):
            if text.strip():
                rows.append(json.loads(text))
        return out.returncode, rows

    def one(self, command, *args, **kw):
        code, rows = self.call(command, *args, **kw)
        if code != 0 or len(rows) != 1:
            raise ConfigError("channel %s failed (exit %s): %s" % (command, code, rows[:1]))
        return rows[0]

    def features(self):
        return set(self.one("version", keyed=False).get("features") or ())

    def identity(self):
        row = self.one("identity")
        if row.get("error"):
            raise ConfigError("channel identity: %s" % row["error"])
        return row["employee_id"]

    def pending(self, limit=BATCH):
        code, rows = self.call("pending", "--limit", str(limit))
        if code != 0:
            raise ConfigError("channel pending failed (exit %s): %s" % (code, rows[:1]))
        return rows

    def claim(self, message_id):
        code, rows = self.call("claim", "--message", message_id)
        return rows[0] if code == 0 and rows else None

    def ack(self, items):
        return self.call("ack", lines=items)[1]

    def inbound(self, items):
        return self.call("inbound", lines=items)[1]

    def hop(self, items):
        return self.call("hop", lines=items)[1]

    def uncertain(self):
        code, rows = self.call("uncertain")
        if code != 0:
            raise ConfigError("channel uncertain failed (exit %s): %s" % (code, rows[:1]))
        return rows

    # Team ask T2 (synthetic feature team_ask, docs/channel-contract.md §4.3).

    def asks_out(self, members):
        args = []
        for member in members:
            args += ["--member", member]
        code, rows = self.call("asks-out", *args)
        if code != 0:
            raise ConfigError("channel asks-out failed (exit %s): %s" % (code, rows[:1]))
        return rows

    def ask_leg(self, items):
        return self.call("ask-leg", lines=items)[1]

    def ask_in(self, items):
        return self.call("ask-in", lines=items)[1]

    # Claim C2 (synthetic feature request_claim, docs/request-claims.md).

    def claims_via(self, employee):
        args = ("--employee", employee) if employee else ("--none",)
        code, rows = self.call("claims-via", *args)
        if code != 0 or len(rows) != 1 or rows[0].get("result") == "rejected":
            raise ConfigError("channel claims-via failed (exit %s): %s" % (code, rows[:1]))
        return rows[0]

    def claims_out(self):
        code, rows = self.call("claims-out")
        if code != 0:
            raise ConfigError("channel claims-out failed (exit %s): %s" % (code, rows[:1]))
        return rows

    def claim_in(self, items):
        return self.call("claim-in", lines=items)[1]

    def claim_result(self, items):
        return self.call("claim-result", lines=items)[1]

    def ask_claim_in(self, items):
        return self.call("ask-claim-in", lines=items)[1]

    def leg_handled(self, source, external_id):
        code, rows = self.call("leg-handled", "--source", source, "--external-id", external_id)
        return rows[0] if rows else {"result": "rejected", "error": {"code": "exit_%s" % code}}

    def reconcile(self, message_id, outcome, receipt=None, routed_to=None, final=False, note=None):
        args = ["--message", message_id, "--outcome", outcome, "--by", "relay-client"]
        if receipt:
            args += ["--receipt", receipt]
        if routed_to:
            args += ["--routed-to", routed_to]    # synthetic #188, feature reconcile.routed_to
        if final:
            args += ["--final"]                   # S5 / issue #12, feature reconcile.final
        if note:
            args += ["--note", note]
        code, rows = self.call("reconcile", *args)
        return rows[0] if rows else {"result": "rejected", "error": {"code": "exit_%s" % code}}


# ---- state ----------------------------------------------------------------------------------------------------

class State(object):
    """Client-local JSON (0600, atomic replace). `questions[home][event_id] = {env: envelope id, at}` remembers which
    inbound event was a question, only to fill a reply's `answers` hint (it carries no authority, §3); entries older
    than the relay's 7-day expiry are pruned (n3). `inflight[message_id]` is a sent message waiting for the
    recipient's ack while its claim lasts.

    Team ask T2: `legs[envelope id]` = {home, project, ask, member, at}, a leg this host's asker sent and recorded,
    polled until the relay says acked (dropped) or rejected/expired (recorded as the member's leg_failed pass).
    `legs_in[home][event id]` = {env, asker, project, ask, at}, a leg fed to a member here: a reply to that event
    goes back as the leg's answer, and only that asker may stand it down. Pruned like question hints."""

    def __init__(self, path):
        self.path = path
        try:
            with open(path, encoding="utf-8") as handle:
                data = json.load(handle)
        except FileNotFoundError:
            data = {}
        self.questions = data.get("questions") or {}
        self.inflight = data.get("inflight") or {}
        self.legs = data.get("legs") or {}
        self.legs_in = data.get("legs_in") or {}
        # Claim C2: claims[message id] = {home, at, env}, a held row's claim sent to the coordinator (member side).
        self.claims = data.get("claims") or {}
        # claims_silent[coordinator] = since: a claim to it timed out unanswered and nothing has come back since.
        # While it is known silent, new held rows are released at once (claim_unconfirmed), still claimed.
        self.claims_silent = data.get("claims_silent") or {}
        # C2b: leg_claims[leg envelope id] = {home, asker, at, n, sent, step?, until?, answered_at?}: a team-ask leg
        # this member claimed from its asker before feeding it (member side).
        self.leg_claims = data.get("leg_claims") or {}

    def leg_in(self, employee_id, event_id):
        return (self.legs_in.get(employee_id) or {}).get(event_id or "")

    def leg_in_by_env(self, employee_id, env_id):
        for event_id, value in (self.legs_in.get(employee_id) or {}).items():
            if value.get("env") == env_id:
                return event_id, value
        return None, None

    def hint(self, employee_id, event_id):
        value = (self.questions.get(employee_id) or {}).get(event_id or "")
        return value.get("env") if isinstance(value, dict) else value

    def prune(self, now):
        cutoff = iso(now - HINT_KEEP)
        for home, hints in self.questions.items():
            for event_id, value in list(hints.items()):
                if not isinstance(value, dict):
                    hints[event_id] = {"env": value, "at": iso(now)}   # an R4a entry: kept, dated from now
                elif value.get("at", "") < cutoff:
                    del hints[event_id]
        for home, legs in self.legs_in.items():
            for event_id, value in list(legs.items()):
                if value.get("at", "") < cutoff:
                    del legs[event_id]
        for env_id, value in list(self.leg_claims.items()):   # C2b: a leg the relay expired is never listed again
            if value.get("at", "") < cutoff:
                del self.leg_claims[env_id]

    def save(self):
        folder = os.path.dirname(os.path.abspath(self.path))
        fd, tmp = tempfile.mkstemp(prefix=".relay-client-", dir=folder)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump({"questions": self.questions, "inflight": self.inflight, "legs": self.legs,
                           "legs_in": self.legs_in, "claims": self.claims,
                           "claims_silent": self.claims_silent, "leg_claims": self.leg_claims}, handle, sort_keys=True)
            os.chmod(tmp, 0o600)
            os.replace(tmp, self.path)
        except BaseException:
            if os.path.exists(tmp):
                os.unlink(tmp)
            raise


# ---- envelopes ------------------------------------------------------------------------------------------------

def render_body(env):
    """The header block Fieldpost writes, so `question-id:` relay links keep working in the recipient home."""
    lines = ["from: " + env["from"], "message-id: " + env["id"], "to: " + env["to"]]
    if env.get("recipient_work_id"):
        lines.append("work-id: " + env["recipient_work_id"])
    if env.get("kind") == "question" and env.get("question_id"):
        lines.append("question-id: " + env["question_id"])
    if env.get("level") and env["level"] != "normal":
        lines.append("level: " + env["level"])
    lines.append("sent-at: " + env["sent_at"])
    return "\n".join(lines) + "\n\n---\n\n" + env["body"]


def sent_at(value):
    """The relay takes `YYYY-MM-DDTHH:MM:SS(.ffffff)Z`; Synthetics writes the same shape."""
    return value if isinstance(value, str) and value.endswith("Z") else value.replace("+00:00", "Z")


def envelope(row, hint, to=None):
    env = {"v": 1, "id": row["message_id"], "from": row["sender"], "to": to or row["to"], "kind": row["kind"],
           "sent_at": sent_at(row["created_at"]), "body": row["body"]}
    for key in ("thread", "recipient_work_id", "project"):
        if row.get(key):
            env[key] = row[key]
    if row.get("level") and row["level"] != "normal":
        env["level"] = row["level"]
    if row["kind"] == "question":
        env["question_id"] = row["question_id"]
    elif row["kind"] == "hop":
        hop = dict(row.get("hop") or {})
        if hop.get("since"):
            hop["since"] = sent_at(hop["since"])
        env["hop"] = hop
    elif hint:
        env["answers"] = hint          # a hint only: the server sets or strips the real value (F1)
        env["in_reply_to"] = hint
    return env


def team_envelope(env_id, sender, to, step, project, ask, leg, body, created_at, level=None):
    """Team ask T2: a `team` envelope (relay README): one step on a leg, never an inbox event."""
    env = {"v": 1, "id": env_id, "from": sender, "to": to, "kind": "team", "sent_at": sent_at(created_at),
           "body": body, "team_ask": {"step": step, "project": project, "ask": ask, "leg": leg}}
    if level and level != "normal":
        env["level"] = level
    return env


# ---- the client -----------------------------------------------------------------------------------------------

class Home(object):
    def __init__(self, employee_id, channel, token):
        self.employee_id, self.channel, self.token = employee_id, channel, token


class RelayClient(object):
    def __init__(self, tenant, homes, transport, state, aliases=None, clock=None, remote_members=None,
                 claims_via=None, claim_wait=CLAIM_WAIT):
        self.tenant, self.homes, self.transport, self.state = tenant, homes, transport, state
        self.aliases = dict(aliases or {})
        self.remote_members = list(remote_members or [])
        self.claims_via, self.claim_wait = claims_via, claim_wait
        self.clock = clock or utcnow
        self.report = []
        self.unsettled = {}

    @classmethod
    def from_config(cls, path, transport=None):
        with open(path, encoding="utf-8") as handle:
            cfg = json.load(handle)
        homes = []
        for item in cfg.get("homes") or []:
            with open(item["token_file"], encoding="utf-8") as handle:
                token = handle.read().strip()
            channel = Channel(item["home"], item["key_file"], cfg.get("synthetics"), cfg.get("pythonpath"))
            homes.append(Home(item["employee_id"], channel, token))
        aliases = cfg.get("aliases") or {}
        for name, target in aliases.items():
            if not EMPLOYEE_RE.fullmatch(target or ""):
                raise ConfigError("alias %r must name an employee ID" % name)
        remote = cfg.get("remote_members") or []
        if not isinstance(remote, list) or not all(isinstance(m, str) and EMPLOYEE_RE.fullmatch(m) for m in remote):
            raise ConfigError("remote_members must list employee IDs")
        via = cfg.get("claims_via")
        if via is not None and not (isinstance(via, str) and EMPLOYEE_RE.fullmatch(via)):
            raise ConfigError("claims_via must be an employee ID")
        wait = cfg.get("claim_wait_seconds", CLAIM_WAIT)
        if isinstance(wait, bool) or not isinstance(wait, int) or not 60 <= wait <= 86400:
            raise ConfigError("claim_wait_seconds must be 60-86400")
        return cls(cfg["tenant"], homes, transport or HttpTransport(cfg["server"]), State(cfg["state"]),
                   aliases=aliases, remote_members=remote, claims_via=via, claim_wait=wait)

    def note(self, home, what, **fields):
        self.report.append(dict(fields, home=home.employee_id, what=what))

    def pin(self):
        """Each home must be the employee its config names (channel identity); a mismatched home is left out."""
        pinned = []
        for home in self.homes:
            try:
                got = home.channel.identity()
            except ConfigError as exc:
                self.note(home, "pin_failed", error=str(exc))   # this home only; the others still run
                continue
            if got != home.employee_id:
                self.note(home, "pin_mismatch", identity=got)
                continue
            pinned.append(home)
        self.homes = pinned
        return pinned

    def run_once(self):
        """Per home: reconcile uncertain rows, poll sent ones (so a question's delivery is recorded before a hop for
        it is fed), feed the inbox, then send what is pending."""
        self.report = []
        self.final_unsupported = set()
        for home in self.homes:
            features = home.channel.features()
            self.reconcile(home, features)
            self.poll(home, features)
            self.claims_sync(home, features)
            self.inbound(home, features)
            self.outbound(home, features)
            self.team_out(home, features)
            self.claims_out(home, features)
        self.state.prune(self.clock())
        self.state.save()
        return self.report

    def receipt(self, kind, message_id, event_id):
        if kind == "hop":
            return "relay:%s:hop:%s" % (self.tenant, message_id)   # a hop is no inbox event (contract §4.1)
        if not event_id:
            return "relay:%s:team:%s" % (self.tenant, message_id)  # a team step recorded in the asker's ledger
        return "relay:%s:%s" % (self.tenant, event_id)

    def statuses(self, home, ids):
        """{id: status item} from the relay, in batches; TransportDown propagates."""
        out = {}
        for start in range(0, len(ids), BATCH):
            chunk = ids[start:start + BATCH]
            status, body = self.transport.request("GET", "/v1/status", home.token, query="ids=" + ",".join(chunk))
            if status != 200:
                raise TransportDown("status answered %d" % status, reached=True)
            for item in (body or {}).get("statuses") or []:
                out[item.get("id")] = item
        return out

    # -- final failures (S5, issue #12) ---------------------------------------------------------------------

    @staticmethod
    def final_note(state, error=None):
        """The reason a relay state means "never deliverable": expired or rejected (None for any other state)."""
        if state not in ("expired", "rejected"):
            return None
        return "relay %s%s" % (state, ": %s" % error if error and isinstance(error, str) else "")

    def has_final(self, home, features):
        """True when this home's Synthetics has `reconcile.final`; else `reconcile_final_unsupported`, once per home
        per pass, and the caller keeps today's behaviour (the row returns to pending, no notice)."""
        if "reconcile.final" in features:
            return True
        if home.employee_id not in self.final_unsupported:
            self.final_unsupported.add(home.employee_id)
            self.note(home, "reconcile_final_unsupported")
        return False

    def notify_final(self, home, mid, note, features):
        """After a non-retryable `failed` ack (already final in the home), add the sender's one notice with
        `reconcile --final` (allowed from failed; a repeat is a duplicate and never notifies twice)."""
        if not self.has_final(home, features):
            return
        result = home.channel.reconcile(mid, "failed", final=True, note=note)
        if result.get("result") in ("recorded", "duplicate"):
            self.note(home, "failed_final", message_id=mid)
        else:
            self.note(home, "reconcile_refused", message_id=mid, error=result.get("error"))

    # -- reconcile (R4b) -----------------------------------------------------------------------------------

    def reconcile(self, home, features=()):
        """The only way out of `uncertain` (contract §4): acked -> delivered with the relay receipt; rejected or
        expired -> failed --final (S5, issue #12: never resent, one notice to the sender; on a Synthetics without
        `reconcile.final`, plain failed as before); unknown -> failed, which returns the row to pending;
        stored/fetched -> left uncertain.

        An alias-addressed question reconciled delivered gets routed_to (synthetic #188), re-resolved from the
        row's own `to` and never from inflight state, which the lease path and this method both drop (Vesper's
        n1). A home without `reconcile.routed_to`, or an alias no longer in config, is still recorded delivered
        (it was), and reported `reconciled_unrouted`: its answer will arrive plain unless the operator runs
        `synthetics question-routed`."""
        rows = home.channel.uncertain()
        unsettled = set()
        self.unsettled[home.employee_id] = unsettled
        if not rows:
            return
        for row in rows:
            self.state.inflight.pop(row["message_id"], None)   # the claim is gone; reconcile owns it now
            if row.get("question_id"):
                unsettled.add(row["question_id"])
        try:
            found = self.statuses(home, [row["message_id"] for row in rows])
        except TransportDown:
            self.note(home, "reconcile_down", count=len(rows))
            return
        for row in rows:
            mid = row["message_id"]
            item = found.get(mid) or {"state": "unknown"}
            state = item.get("state")
            if state == "acked":
                routed_to, unrouted = self.reconcile_route(home, row, features, item.get("recipient"))
                result = home.channel.reconcile(mid, "delivered", self.receipt(row.get("kind"), mid,
                                                                                item.get("event_id")),
                                                routed_to=routed_to)
                outcome = "unrouted" if unrouted else "delivered"
            elif state in ("rejected", "expired", "unknown"):
                note = self.final_note(state, item.get("error"))
                final = note is not None and self.has_final(home, features)
                result = home.channel.reconcile(mid, "failed", final=final, note=note if final else None)
                outcome = "failed"
            else:
                self.note(home, "uncertain_waiting", message_id=mid, relay_state=state)
                continue
            if result.get("result") in ("recorded", "duplicate"):
                unsettled.discard(row.get("question_id"))
                if outcome == "unrouted":
                    self.note(home, "reconciled_delivered", message_id=mid, relay_state=state)
                extra = {"final": final} if outcome == "failed" else {}
                self.note(home, "reconciled_" + outcome, message_id=mid, relay_state=state, **extra)
            else:
                self.note(home, "reconcile_refused", message_id=mid, error=result.get("error"))

    def reconcile_route(self, home, row, features, recipient=None):
        """(routed_to, unrouted) for a row reconciled delivered: only an alias-addressed question has one.

        The relay's status names the envelope's real recipient (relay #9 L1); that wins over the alias as configured
        now, which may have been retargeted since the send. A difference is reported
        `reconcile_recipient_mismatch`. A status without a well-formed recipient (an older relay) falls back to
        config."""
        to = row.get("to")
        if row.get("kind") != "question" or EMPLOYEE_RE.fullmatch(to or ""):
            return None, False
        configured = self.resolve(to)
        if not (isinstance(recipient, str) and EMPLOYEE_RE.fullmatch(recipient)):
            recipient = None
        if "reconcile.routed_to" not in features:
            return None, True
        if recipient is not None and recipient != configured:
            self.note(home, "reconcile_recipient_mismatch", message_id=row["message_id"], recipient=recipient,
                      configured=configured)
        target = recipient or configured
        if target is None:
            return None, True
        return target, False

    # -- outbound ------------------------------------------------------------------------------------------

    def resolve(self, to):
        """A canonical employee ID as is; an alias from config; else None (unknown_alias)."""
        if EMPLOYEE_RE.fullmatch(to or ""):
            return to
        target = self.aliases.get(to or "")
        return target if EMPLOYEE_RE.fullmatch(target or "") else None

    def refuse(self, home, mid, reason, retryable=False):
        home.channel.ack([{"v": 1, "message_id": mid, "outcome": "failed", "retryable": retryable,
                           "detail": {"reason": reason}}])
        self.note(home, reason, message_id=mid)

    def outbound(self, home, features):
        for row in home.channel.pending():
            mid = row["message_id"]
            if mid in self.state.inflight:
                continue
            claimed = home.channel.claim(mid)
            if not claimed or claimed.get("state") != "claimed":
                continue
            if claimed.get("sender") != home.employee_id:
                self.refuse(home, mid, "sender_mismatch")      # (b): refused before any network call
                continue
            to = self.resolve(claimed.get("to"))
            if to is None:
                self.refuse(home, mid, "unknown_alias")
                continue
            routed_to = None
            if to != claimed.get("to") and claimed.get("kind") == "question":
                if "ack.routed_to" not in features:
                    self.refuse(home, mid, "needs_routed_to")  # its answer could never be correlated (F2)
                    continue
                routed_to = to
            env = self.team_reply(home, claimed, to)
            if env == "unknown_leg":
                self.refuse(home, mid, "unknown_leg")
                continue
            if env is None:
                env = envelope(claimed, self.state.hint(home.employee_id, claimed.get("in_reply_to")), to=to)
            try:
                status, body = self.transport.request("POST", "/v1/send", home.token, lines=[env])
            except TransportDown as exc:
                if exc.reached:
                    # It may be stored: never a blind resend; reconcile decides from status.
                    home.channel.ack([{"v": 1, "message_id": mid, "outcome": "uncertain",
                                       "detail": {"reason": "relay_send_unknown"}}])
                    self.note(home, "send_uncertain", message_id=mid)
                else:
                    self.refuse(home, mid, "relay_unreachable", retryable=True)
                continue
            result = (body or {}).get("results", [{}])[0] if status == 200 else {}
            if result.get("result") in ("accepted", "duplicate"):
                entry = {"home": home.employee_id, "claimed_at": iso(self.clock()), "kind": env["kind"]}
                if claimed.get("question_id"):
                    entry["question_id"] = claimed["question_id"]
                if routed_to:
                    entry["routed_to"] = routed_to
                self.state.inflight[mid] = entry
                self.note(home, "sent", message_id=mid)
            else:
                error = result.get("error") or "http_%d" % status
                retryable = bool(result.get("retry"))
                rows = home.channel.ack([{"v": 1, "message_id": mid, "outcome": "failed",
                                          "retryable": retryable, "detail": {"relay_error": error}}])
                self.note(home, "send_rejected", message_id=mid, error=error)
                if not retryable and status == 200 and rows and rows[0].get("result") in ("recorded", "duplicate"):
                    self.notify_final(home, mid, "relay refused the send: %s" % error, features)

    def poll(self, home, features=()):
        mine = sorted((mid, item) for mid, item in self.state.inflight.items() if item["home"] == home.employee_id)
        if not mine:
            return
        try:
            found = self.statuses(home, [mid for mid, _ in mine])
        except TransportDown:
            return   # the claim's own lease turns it uncertain if this lasts; reconcile takes it from there
        now = self.clock()
        for mid, entry in mine:
            item = found.get(mid) or {"state": "unknown"}
            state = item.get("state")
            if state == "acked":
                ack = {"v": 1, "message_id": mid, "outcome": "delivered",
                       "receipt": self.receipt(entry.get("kind"), mid, item.get("event_id"))}
                if entry.get("routed_to"):
                    ack["routed_to"] = entry["routed_to"]          # alias-addressed question (F2, R3 G4)
            elif state in ("rejected", "expired", "unknown"):
                ack = {"v": 1, "message_id": mid, "outcome": "failed", "retryable": state == "unknown",
                       "detail": {"relay_state": state, "relay_error": item.get("error")}}
            else:
                claimed_at = parse_ts(entry.get("claimed_at") or iso(now))
                if now - claimed_at < LEASE - LEASE_MARGIN:
                    continue   # stored/fetched: the recipient hasn't acked yet
                # The lease is about to end with the recipient offline: say so (outbox_stuck shows it) and let
                # reconcile record the outcome once status says acked, rejected or expired.
                ack = {"v": 1, "message_id": mid, "outcome": "uncertain", "detail": {"reason": "relay_stored"}}
            rows = home.channel.ack([ack])
            self.state.inflight.pop(mid, None)
            if rows and rows[0].get("result") in ("recorded", "duplicate"):
                self.note(home, "uncertain_stored" if ack["outcome"] == "uncertain" else "acked_" + ack["outcome"],
                          message_id=mid)
                note = self.final_note(state, item.get("error")) if ack["outcome"] == "failed" else None
                if note is not None:
                    self.notify_final(home, mid, note, features)
            else:
                # e.g. the claim lapsed into uncertain: reconcile takes it on the next pass.
                self.note(home, "ack_refused", message_id=mid, rows=rows)

    # -- inbound -------------------------------------------------------------------------------------------

    def inbound(self, home, features):
        try:
            status, body = self.transport.request("GET", "/v1/inbox", home.token, query="limit=%d" % BATCH)
        except TransportDown:
            return
        if status != 200:
            return
        acks = []
        questions = self.state.questions.setdefault(home.employee_id, {})
        for env in body.get("envelopes") or []:
            if env.get("to") != home.employee_id:
                # (c): mail for anyone but the pinned employee is never fed.
                acks.append({"id": env.get("id"), "result": "rejected", "error": "wrong_recipient"})
                self.note(home, "wrong_recipient", envelope=env.get("id"))
                continue
            if env.get("kind") == "claim":
                ack = self.inbound_claim(home, env, features)
                if ack:
                    acks.append(ack)
                continue
            if env.get("kind") == "hop":
                ack = self.inbound_hop(home, env, features)
                if ack:
                    acks.append(ack)
                continue
            if env.get("kind") == "team" or env.get("team_ask"):
                if "team_ask" not in features:
                    # A leg this home can't pass, or a step it can't record: the asker counts it leg_failed.
                    acks.append({"id": env["id"], "result": "rejected", "error": "team_ask_unsupported"})
                    self.note(home, "team_ask_unsupported", envelope=env["id"])
                    continue
                if env.get("kind") == "team":
                    ack = self.inbound_team(home, env)
                    if ack:
                        acks.append(ack)
                    continue
            if env.get("team_ask") and self.claims_via:
                gate = self.leg_gate(home, env)
                if gate == "wait":
                    continue          # unacked: listed again once its 60 s lease runs out
                if isinstance(gate, dict):
                    acks.append(gate)
                    continue
            line = self.feed_line(env)
            if env.get("team_ask"):
                line["team_ask"] = {"project": env["team_ask"]["project"], "ask": env["team_ask"]["ask"],
                                    "asker": env["from"]}
            rows = home.channel.inbound([line])
            row = rows[0] if rows else {}
            code = (row.get("error") or {}).get("code")
            plain = None
            if row.get("result") == "rejected" and code == "invalid_state" and "question_id" in line:
                # The home won't take it as that question's answer: fed again as a plain message; the server
                # closes its row on our ack and reports it uncorrelated (`plain`, Vesper R4a L2). The channel
                # says late_reply only when the question is closed and the sender is its recipient.
                late = bool((row.get("error") or {}).get("late_reply"))
                line.pop("question_id")
                rows = home.channel.inbound([line])
                row = rows[0] if rows else {}
                code = (row.get("error") or {}).get("code")
                plain = {"plain": True, "late_reply": True} if late else {"plain": True}
                self.note(home, "late_reply" if late else "uncorrelated_reply", envelope=env["id"])
            if row.get("result") in ("accepted", "duplicate") and row.get("event_id"):
                ack = {"id": env["id"], "result": row["result"], "event_id": row["event_id"]}
                ack.update(plain or {})
                acks.append(ack)
                if env.get("kind") == "question":
                    questions[row["event_id"]] = {"env": env["id"], "at": iso(self.clock())}
                if env.get("team_ask"):
                    self.state.leg_claims.pop(env["id"], None)
                    self.state.legs_in.setdefault(home.employee_id, {})[row["event_id"]] = {
                        "env": env["id"], "asker": env["from"], "project": env["team_ask"]["project"],
                        "ask": env["team_ask"]["ask"], "at": iso(self.clock())}
                    self.note(home, "leg_fed", envelope=env["id"])
            elif row.get("result") == "rejected":
                acks.append({"id": env["id"], "result": "rejected",
                             "error": code if code and ERROR_RE.fullmatch(code) else "rejected"})
        if acks:
            try:
                self.transport.request("POST", "/v1/ack", home.token, lines=acks)
            except TransportDown:
                pass   # the inbox lists them again once their lease ends; feeding again is a duplicate (a)

    def inbound_hop(self, home, env, features):
        """A hop notice goes to `channel hop` (contract §4.1), never into the inbox. Returns the relay ack, or None
        to leave it in the relay inbox for a later pass."""
        if "hop" not in features:
            self.note(home, "hop_unsupported", envelope=env["id"])
            return {"id": env["id"], "result": "rejected", "error": "hop_unsupported"}
        hop = env.get("hop") or {}
        line = {"v": 1, "question_id": hop.get("question_id"), "hop": hop.get("hop"), "since": hop.get("since"),
                "via": hop.get("via"), "sender": env["from"]}
        if hop.get("person"):
            line["person"] = hop["person"]
        rows = home.channel.hop([line])
        row = rows[0] if rows else {}
        if row.get("result") in ("recorded", "duplicate", "stale"):
            self.note(home, "hop_" + row["result"], envelope=env["id"])
            return {"id": env["id"], "result": "accepted"}
        code = (row.get("error") or {}).get("code")
        if row.get("result") != "rejected":
            self.note(home, "hop_failed", envelope=env["id"])
            return None
        if code == "invalid_state" and self.question_unsettled(home, hop.get("question_id")):
            # Vesper's #187 note: the home takes a hop only from the channel that delivered the question, and
            # that delivery is still claimed or uncertain here. Hold it (no ack) until it is settled; the relay
            # inbox lists it again once its lease (60 s) has run out.
            self.note(home, "hop_held", envelope=env["id"])
            return None
        self.note(home, "hop_rejected", envelope=env["id"], error=code)
        return {"id": env["id"], "result": "rejected", "error": code if code and ERROR_RE.fullmatch(code) else "rejected"}

    def question_unsettled(self, home, question_id):
        if not question_id:
            return False
        if question_id in self.unsettled.get(home.employee_id, ()):
            return True
        return any(item.get("question_id") == question_id and item["home"] == home.employee_id
                   for item in self.state.inflight.values())

    # -- team asks across hosts (T2; synthetic feature team_ask) ---------------------------------------------

    def team_reply(self, home, claimed, to):
        """Member side: a `team` envelope for a pending row that answers or passes a leg fed here; None for any
        other row; "unknown_leg" for a pass whose leg this client doesn't know (it must never go out as text)."""
        leg = self.state.leg_in(home.employee_id, claimed.get("in_reply_to"))
        kind = claimed.get("kind")
        if kind == "team_pass":
            if leg is None or leg["asker"] != to:
                return "unknown_leg"
            step = "pass"
        elif kind == "message" and leg is not None and leg["asker"] == to:
            step = "answer"            # condition a: a text reply to a leg is always an answer
        else:
            return None
        return team_envelope(claimed["message_id"], home.employee_id, to, step, leg["project"], leg["ask"],
                             leg["env"], claimed["body"], claimed["created_at"], claimed.get("level"))

    def inbound_team(self, home, env):
        """A `team` envelope to this home: answer/pass from a member on its leg (asker side), or handled from the
        asker (member side). Returns the relay ack."""
        team = env["team_ask"]
        reject = lambda code: {"id": env["id"], "result": "rejected",
                               "error": code if isinstance(code, str) and ERROR_RE.fullmatch(code) else "rejected"}
        if team["step"] == "handled":
            event_id, leg = self.state.leg_in_by_env(home.employee_id, team["leg"])
            if leg is None or leg["asker"] != env["from"]:
                # Only the asker that sent the leg may stand it down.
                self.note(home, "handled_refused", envelope=env["id"], leg=team["leg"])
                return reject("unknown_leg")
            row = home.channel.leg_handled("relay:" + self.tenant, team["leg"])
            if row.get("result") in ("settled", "late"):
                self.note(home, "leg_" + row["result"], envelope=env["id"], leg=team["leg"])
                return {"id": env["id"], "result": "accepted"}
            code = (row.get("error") or {}).get("code")
            self.note(home, "handled_rejected", envelope=env["id"], error=code)
            return reject("unknown_leg" if code == "unknown_message" else code)
        line = {"v": 1, "project": team["project"], "ask": team["ask"], "member": env["from"], "kind": team["step"]}
        line["body" if team["step"] == "answer" else "reason"] = env["body"]
        rows = home.channel.ask_in([line])
        row = rows[0] if rows else {}
        result = row.get("result")
        if result in ("recorded", "duplicate"):
            self.note(home, "team_%s_%s" % (team["step"], result), envelope=env["id"])
            return {"id": env["id"], "result": "accepted"}
        if result == "late":
            if team["step"] != "answer":
                self.note(home, "team_pass_late", envelope=env["id"])
                return {"id": env["id"], "result": "accepted"}
            # The ask had already ended: the answer text still reaches the asker, as a plain message.
            fed = home.channel.inbound([self.feed_line(env)])
            fed = fed[0] if fed else {}
            if fed.get("result") in ("accepted", "duplicate") and fed.get("event_id"):
                self.note(home, "team_answer_late", envelope=env["id"])
                return {"id": env["id"], "result": fed["result"], "event_id": fed["event_id"], "plain": True}
            return reject((fed.get("error") or {}).get("code"))
        code = (row.get("error") or {}).get("code")
        self.note(home, "team_%s_rejected" % team["step"], envelope=env["id"], error=code)
        return reject(code)

    def leg_id(self, home, project, ask, member, what):
        """Deterministic envelope id per (asker home, ask, member, step): a resend after a crash is a relay duplicate,
        never a second leg."""
        key = "\x1f".join((self.tenant, home.employee_id, project, ask, member, what)).encode("utf-8")
        return "message-" + hashlib.sha256(key).hexdigest()[:32]

    def send_env(self, home, env):
        """("sent", None) | ("refused", error) | ("down", None). Ids are deterministic, so "down" is retried as is."""
        try:
            status, body = self.transport.request("POST", "/v1/send", home.token, lines=[env])
        except TransportDown:
            return "down", None
        result = (body or {}).get("results", [{}])[0] if status == 200 else {}
        if result.get("result") in ("accepted", "duplicate"):
            return "sent", None
        if status != 200 or result.get("retry"):
            return "down", None
        return "refused", result.get("error") or "rejected"

    def team_out(self, home, features):
        """Asker side, after outbound: poll sent legs, then send each new leg and stand down each ended one."""
        if "team_ask" not in features or not self.remote_members:
            return
        self.poll_legs(home)
        try:
            lines = home.channel.asks_out(self.remote_members)
        except ConfigError as exc:
            self.note(home, "asks_out_failed", error=str(exc))
            return
        for line in lines:
            if line.get("member") not in self.remote_members:
                continue      # never send an ask to anyone this client wasn't told to route (condition b)
            if line.get("ended"):
                self.stand_down(home, line)
            else:
                self.send_leg(home, line)

    def leg_line(self, line, **extra):
        return dict({"v": 1, "project": line["project"], "ask": line["ask"], "member": line["member"]}, **extra)

    def send_leg(self, home, line):
        env_id = self.leg_id(home, line["project"], line["ask"], line["member"], "leg")
        env = {"v": 1, "id": env_id, "from": home.employee_id, "to": line["member"], "kind": "message",
               "sent_at": sent_at(line["at"]), "body": line["body"],
               "team_ask": {"project": line["project"], "ask": line["ask"]}}
        if line.get("level") and line["level"] != "normal":
            env["level"] = line["level"]
        state, error = self.send_env(home, env)
        if state == "down":
            self.note(home, "leg_send_down", envelope=env_id)
            return
        rows = home.channel.ask_leg([self.leg_line(line, envelope_id=env_id)])
        result = (rows[0] if rows else {}).get("result")
        if result == "final":
            # The ask ended between asks-out and now: stand the just-sent leg down at once.
            self.note(home, "leg_final", envelope=env_id)
            if state == "sent":
                self.send_env(home, team_envelope(self.leg_id(home, line["project"], line["ask"], line["member"],
                                                              "handled"), home.employee_id, line["member"],
                                                  "handled", line["project"], line["ask"], env_id, "", iso(self.clock())))
            return
        if result not in ("recorded", "duplicate"):
            self.note(home, "leg_record_refused", envelope=env_id, error=(rows[0] if rows else {}).get("error"))
            return
        if state == "refused":
            # c-b: a leg the relay won't carry counts as the member's pass (leg_failed).
            self.ask_failed(home, line, env_id, error)
            return
        self.state.legs[env_id] = {"home": home.employee_id, "project": line["project"], "ask": line["ask"],
                                   "member": line["member"], "at": iso(self.clock())}
        self.state.save()     # recorded in the ledger: keep polling it even if this pass dies
        self.note(home, "leg_sent", envelope=env_id)

    def ask_failed(self, home, leg, env_id, why):
        rows = home.channel.ask_in([self.leg_line(leg, kind="failed")])
        result = (rows[0] if rows else {}).get("result")
        self.note(home, "leg_failed", envelope=env_id, relay=why, result=result)
        return result in ("recorded", "duplicate", "late")

    def stand_down(self, home, line):
        leg = line.get("envelope")
        if leg:
            env = team_envelope(self.leg_id(home, line["project"], line["ask"], line["member"], "handled"),
                                home.employee_id, line["member"], "handled", line["project"], line["ask"], leg, "",
                                iso(self.clock()))
            state, error = self.send_env(home, env)
            if state == "down":
                self.note(home, "handled_send_down", envelope=env["id"])
                return
            if state == "refused":
                self.note(home, "handled_refused_by_relay", envelope=env["id"], error=error)
        rows = home.channel.ask_leg([self.leg_line(line, handled=True)])
        self.state.legs.pop(leg, None)
        self.note(home, "leg_stood_down", leg=leg, result=(rows[0] if rows else {}).get("result"))

    def poll_legs(self, home):
        mine = sorted((env_id, leg) for env_id, leg in self.state.legs.items() if leg["home"] == home.employee_id)
        if not mine:
            return
        try:
            found = self.statuses(home, [env_id for env_id, _ in mine])
        except TransportDown:
            return
        for env_id, leg in mine:
            state = (found.get(env_id) or {}).get("state", "unknown")
            if state == "acked":
                self.state.legs.pop(env_id)
            elif state in ("rejected", "expired"):
                if self.ask_failed(home, leg, env_id, state):
                    self.state.legs.pop(env_id)
            elif state == "unknown":
                self.note(home, "leg_status_unknown", envelope=env_id)
                self.state.legs.pop(env_id)

    # -- who's on it across hosts (claim C2; synthetic feature request_claim) ------------------------------------

    def claims_sync(self, home, features):
        """Tell the home who coordinates (it keeps the latest value; unset -> no hop)."""
        if "request_claim" not in features:
            return
        try:
            home.channel.claims_via(self.claims_via)
        except ConfigError as exc:
            self.note(home, "claims_via_failed", error=str(exc))

    def claim_env_id(self, home, ref, what):
        key = "\x1f".join((self.tenant, home.employee_id, ref, what)).encode("utf-8")
        return "message-" + hashlib.sha256(key).hexdigest()[:32]

    def claim_env(self, home, to, what, claim):
        return {"v": 1, "id": self.claim_env_id(home, claim["ref"], what), "from": home.employee_id, "to": to,
                "kind": "claim", "sent_at": iso(self.clock()), "body": "", "claim": claim}

    def release(self, home, mid, why):
        rows = home.channel.claim_result([{"v": 1, "message_id": mid, "result": "unconfirmed"}])
        self.state.claims.pop(mid, None)
        self.note(home, why, message_id=mid, result=(rows[0] if rows else {}).get("result"))

    def claims_out(self, home, features):
        """Member side: each held row sends one claim to the coordinator; no answer within the wait -> released
        claim_unconfirmed (c5). With no coordinator configured, held rows are released at once; while the
        coordinator is known silent (a claim timed out, no answer since), new rows are claimed and released at once."""
        if "request_claim" not in features:
            return
        try:
            lines = home.channel.claims_out()
        except ConfigError as exc:
            self.note(home, "claims_out_failed", error=str(exc))
            return
        now = self.clock()
        for line in lines:
            mid = line.get("message_id")
            if not isinstance(mid, str):
                continue
            if not self.claims_via:
                self.release(home, mid, "claim_unconfirmed")
                continue
            entry = self.state.claims.get(mid)
            if entry is not None:
                if now - parse_ts(entry["at"]) >= timedelta(seconds=self.claim_wait):
                    self.state.claims_silent.setdefault(self.claims_via, iso(now))
                    self.release(home, mid, "claim_unconfirmed")
                elif not entry.get("sent"):
                    self.send_claim(home, mid, entry)
                continue
            claim = {"scope": "request", "step": "claim", "ref": mid, "at": line.get("at")}
            for k in ("k1", "k2"):
                if line.get(k):
                    claim[k] = line[k]
            entry = {"home": home.employee_id, "at": iso(now), "env": self.claim_env(home, self.claims_via,
                                                                                     "claim", claim)}
            self.state.claims[mid] = entry
            self.send_claim(home, mid, entry)
            if mid in self.state.claims and self.claims_via in self.state.claims_silent:
                # Known silent (asleep or down): don't make this reply wait claim_wait too. The claim still went,
                # so the coordinator records it and its answer ends the silence.
                self.release(home, mid, "claim_unconfirmed_silent")

    def send_claim(self, home, mid, entry):
        state, error = self.send_env(home, entry["env"])
        if state == "sent":
            entry["sent"] = True
            self.note(home, "claim_sent", message_id=mid)
        elif state == "refused":
            self.note(home, "claim_refused", message_id=mid, error=error)
            self.release(home, mid, "claim_unconfirmed")
        else:
            self.note(home, "claim_send_down", message_id=mid)   # retried next pass; the wait still runs

    def inbound_claim(self, home, env, features):
        """A claim to this home (it must be the coordinator), or the coordinator's answer to a claim this client
        sent. Returns the relay ack, or None to leave it in the relay inbox for a later pass."""
        reject = lambda code: {"id": env["id"], "result": "rejected",
                               "error": code if isinstance(code, str) and ERROR_RE.fullmatch(code) else "rejected"}
        if "request_claim" not in features:
            self.note(home, "claim_unsupported", envelope=env["id"])
            return reject("claim_unsupported")
        claim = env.get("claim") or {}
        if claim.get("scope") == "ask":
            return self.inbound_ask_claim(home, env, claim, features, reject)
        if claim.get("step") == "claim":
            if self.claims_via != home.employee_id:
                self.note(home, "claim_not_coordinator", envelope=env["id"])
                return reject("not_coordinator")
            line = {"v": 1, "claimant": env["from"], "ref": claim.get("ref"), "at": claim.get("at")}
            for k in ("k1", "k2"):
                if claim.get(k):
                    line[k] = claim[k]
            rows = home.channel.claim_in([line])
            row = rows[0] if rows else {}
            if row.get("result") == "granted":
                answer = {"scope": "request", "step": "granted", "ref": claim["ref"]}
            elif row.get("result") == "held_by" and isinstance(row.get("held_by"), dict):
                held = row["held_by"]
                answer = {"scope": "request", "step": "held_by", "ref": claim["ref"], "holder": held.get("employee"),
                          "until": held.get("until"), "state": held.get("state")}
            else:
                code = (row.get("error") or {}).get("code")
                self.note(home, "claim_in_rejected", envelope=env["id"], error=code)
                return reject(code)
            state, error = self.send_env(home, self.claim_env(home, env["from"], "answer:" + env["id"], answer))
            if state == "down":
                self.note(home, "claim_answer_down", envelope=env["id"])
                return None     # unacked: listed again after its lease; claim-in answers the same claimant the same
            if state == "refused":
                self.note(home, "claim_answer_refused", envelope=env["id"], error=error)
            else:
                self.note(home, "claim_" + answer["step"], envelope=env["id"], claimant=env["from"])
            return {"id": env["id"], "result": "accepted"}
        ref = claim.get("ref")
        if env["from"] == self.claims_via and self.state.claims_silent.pop(env["from"], None) is not None:
            self.note(home, "claim_coordinator_back", envelope=env["id"])   # hops wait for answers again
        entry = self.state.claims.get(ref or "")
        if entry is None or entry.get("home") != home.employee_id:
            self.note(home, "claim_answer_unknown", envelope=env["id"])
            return reject("unknown_claim")
        if env["from"] != entry["env"]["to"]:
            self.note(home, "claim_answer_not_coordinator", envelope=env["id"])
            return reject("not_coordinator")
        item = {"v": 1, "message_id": ref, "result": claim.get("step")}
        if claim.get("step") == "held_by":
            item["held_by"] = {"employee": claim.get("holder"), "until": claim.get("until"),
                               "state": claim.get("state")}
        rows = home.channel.claim_result([item])
        row = rows[0] if rows else {}
        if row.get("result") in ("granted", "cancelled", "released", "duplicate"):
            self.state.claims.pop(ref, None)
            self.note(home, "claim_result_" + row["result"], message_id=ref)
            return {"id": env["id"], "result": "accepted"}
        code = (row.get("error") or {}).get("code")
        self.note(home, "claim_result_rejected", message_id=ref, error=code)
        return reject(code)

    # -- C2b: a remote member claims its team-ask leg from the asker before the leg is fed -------------------------

    def leg_gate(self, home, env):
        """Member side (claims_via set): "feed", "wait" (leave the leg unacked) or a ready ack (the ask ended).
        One claim per attempt goes to the asker. held_by is asked again at the holder's lease end or after 2 min,
        whichever is first. An asker silent for claim_wait (or already known silent) doesn't freeze this member: the
        leg is fed, noted claim_unconfirmed."""
        now = self.clock()
        asker = env["from"]
        entry = self.state.leg_claims.get(env["id"])
        if entry is None or entry.get("home") != home.employee_id:
            entry = {"home": home.employee_id, "asker": asker, "at": iso(now), "n": 0, "sent": False}
            self.state.leg_claims[env["id"]] = entry
            self.send_leg_claim(home, env, entry)
            if asker in self.state.claims_silent:
                self.note(home, "leg_claim_unconfirmed_silent", envelope=env["id"])
                return "feed"
            return "wait"
        step = entry.get("step")
        if step == "granted":
            return "feed"
        if step == "final":
            self.state.leg_claims.pop(env["id"], None)
            self.note(home, "leg_claim_final", envelope=env["id"], state=entry.get("state"))
            return {"id": env["id"], "result": "rejected", "error": "ask_ended"}
        if step == "held_by":
            due = min(parse_ts(entry["until"]), parse_ts(entry["answered_at"]) + timedelta(seconds=LEG_CLAIM_RETRY))
            if now >= due:
                entry.update(step=None, at=iso(now), sent=False)
                entry["n"] += 1
                self.send_leg_claim(home, env, entry)
            return "wait"
        if not entry.get("sent"):
            self.send_leg_claim(home, env, entry)
        if now - parse_ts(entry["at"]) >= timedelta(seconds=self.claim_wait):
            self.state.claims_silent.setdefault(asker, iso(now))
            self.note(home, "leg_claim_unconfirmed", envelope=env["id"])
            return "feed"
        return "wait"

    def send_leg_claim(self, home, env, entry):
        team = env["team_ask"]
        claim = {"scope": "ask", "step": "claim", "ref": env["id"], "project": team["project"], "ask": team["ask"]}
        out = self.claim_env(home, entry["asker"], "leg-claim:%d" % entry["n"], claim)
        state, error = self.send_env(home, out)
        if state == "sent":
            entry["sent"] = True
            self.note(home, "leg_claim_sent", envelope=env["id"])
        elif state == "refused":
            # The relay won't carry it: no answer can come, so the wait decides (fed claim_unconfirmed).
            entry["sent"] = True
            self.note(home, "leg_claim_refused", envelope=env["id"], error=error)
        else:
            self.note(home, "leg_claim_send_down", envelope=env["id"])

    def inbound_ask_claim(self, home, env, claim, features, reject):
        """scope ask. Asker side (step claim): the home notes the member's claim (channel ask-claim-in) and answers.
        Member side (granted/held_by/final): kept for leg_gate, which feeds or drops the leg on its next listing."""
        if claim.get("step") == "claim":
            if "ask_leg_claim" not in features:
                self.note(home, "leg_claim_unsupported", envelope=env["id"])
                return reject("claim_unsupported")
            rows = home.channel.ask_claim_in([{"v": 1, "project": claim["project"], "ask": claim["ask"],
                                               "member": env["from"]}])
            row = rows[0] if rows else {}
            result = row.get("result")
            answer = {"scope": "ask", "step": result, "ref": claim["ref"]}
            if result == "held_by" and isinstance(row.get("held_by"), dict):
                answer.update(holder=row["held_by"].get("employee"), until=row["held_by"].get("until"),
                              state="claimed")
            elif result == "final":
                answer["state"] = row.get("state")
            elif result != "granted":
                error = row.get("error") or {}
                if error.get("reason") == "no_leg":
                    return None   # the leg is sent before it is recorded: asked again after its lease
                self.note(home, "leg_claim_in_rejected", envelope=env["id"], error=error.get("code"))
                return reject(error.get("code"))
            state, error = self.send_env(home, self.claim_env(home, env["from"], "answer:" + env["id"], answer))
            if state == "down":
                self.note(home, "leg_claim_answer_down", envelope=env["id"])
                return None
            self.note(home, "leg_claim_" + result, envelope=env["id"], member=env["from"])
            return {"id": env["id"], "result": "accepted"}
        ref = claim.get("ref") or ""
        entry = self.state.leg_claims.get(ref)
        if env["from"] in self.state.claims_silent and entry is not None and env["from"] == entry["asker"]:
            self.state.claims_silent.pop(env["from"], None)
            self.note(home, "claim_asker_back", envelope=env["id"])
        if entry is None or entry.get("home") != home.employee_id:
            self.note(home, "leg_claim_answer_unknown", envelope=env["id"])
            return reject("unknown_claim")
        if env["from"] != entry["asker"]:
            self.note(home, "leg_claim_answer_not_asker", envelope=env["id"])
            return reject("not_asker")
        entry.update(step=claim["step"], answered_at=iso(self.clock()))
        if claim["step"] == "held_by":
            entry["until"] = claim["until"]
        elif claim["step"] == "final":
            entry["state"] = claim["state"]
        self.note(home, "leg_claim_answer_" + claim["step"], envelope=env["id"])
        return {"id": env["id"], "result": "accepted"}

    def feed_line(self, env):
        line = {"v": 1, "kind": "message", "external_id": env["id"], "occurred_at": env["sent_at"],
                "sender": env["from"], "source": "relay:" + self.tenant, "body": render_body(env)}
        for key in ("thread", "recipient_work_id", "project", "in_reply_to"):
            if env.get(key):
                line[key] = env[key]
        if env.get("level"):
            line["level"] = env["level"]
        if env.get("answers"):
            line["question_id"] = env["answers"]   # only the server's value reaches the home (d)
        return line


def main(argv=None):
    import argparse
    parser = argparse.ArgumentParser(prog="relay-client", description="one relay-client pass for this host")
    parser.add_argument("--config", required=True)
    args = parser.parse_args(argv)
    try:
        client = RelayClient.from_config(args.config)
        client.pin()
        report = client.run_once()
    except (ConfigError, OSError, ValueError, KeyError) as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 2
    for item in report:
        print(json.dumps(item, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
