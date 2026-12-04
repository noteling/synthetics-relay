"""relay-client (P0-r3.1 §3), slice R4a: outbound, inbound feed and question correlation.

One process per host. It talks to each local home only through the Synthetics channel contract (`python -m synthetics
--home H channel ...`, never Store) and to the relay only over its HTTP API. R4a carries messages and questions and
correlates answers; R4b adds reconcile, lease expiry, hops, aliases and the recipient pin on inbound.

Invariants kept here (§3):
  (a) envelope id = the sender's message_id, fed as external_id with a per-tenant source `relay:<tenant>`, so a
      redelivered envelope is a duplicate in the recipient home;
  (b) a pending row whose sender is not the home's pinned identity is acked failed (not retryable) before any
      network call;
  (d) a reply carries `answers` only as a hint; the inbound side feeds `question_id` only from the server's own
      value, so no client can make a reply correlated.

Config (JSON): {"server": URL, "tenant": TENANT_ID, "state": PATH,
                "synthetics": [argv...] (default [python3, -m, synthetics]), "pythonpath": PATH or null,
                "homes": [{"home": PATH, "employee_id": ID, "key_file": PATH, "token_file": PATH}]}
Token and key files are read at start and never put in argv or logs.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import tempfile
from urllib import error as urlerror
from urllib import parse as urlparse
from urllib import request as urlrequest

EMPLOYEE_RE = re.compile(r"^employee-[0-9a-f]{32}$")
ERROR_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
LOCAL_HOSTS = ("127.0.0.1", "localhost", "::1")
BATCH = 50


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


# ---- state ----------------------------------------------------------------------------------------------------

class State(object):
    """Client-local JSON (0600, atomic replace). `questions[home][event_id] = envelope id` remembers which inbound
    event was a question, only to fill a reply's `answers` hint (it carries no authority, §3). `inflight[message_id]`
    is a sent message waiting for the recipient's ack."""

    def __init__(self, path):
        self.path = path
        try:
            with open(path, encoding="utf-8") as handle:
                data = json.load(handle)
        except FileNotFoundError:
            data = {}
        self.questions = data.get("questions") or {}
        self.inflight = data.get("inflight") or {}

    def save(self):
        folder = os.path.dirname(os.path.abspath(self.path))
        fd, tmp = tempfile.mkstemp(prefix=".relay-client-", dir=folder)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump({"questions": self.questions, "inflight": self.inflight}, handle, sort_keys=True)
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


def envelope(row, hint):
    env = {"v": 1, "id": row["message_id"], "from": row["sender"], "to": row["to"], "kind": row["kind"],
           "sent_at": sent_at(row["created_at"]), "body": row["body"]}
    for key in ("thread", "recipient_work_id", "project"):
        if row.get(key):
            env[key] = row[key]
    if row.get("level") and row["level"] != "normal":
        env["level"] = row["level"]
    if row["kind"] == "question":
        env["question_id"] = row["question_id"]
    elif hint:
        env["answers"] = hint          # a hint only: the server sets or strips the real value (F1)
        env["in_reply_to"] = hint
    return env


# ---- the client -----------------------------------------------------------------------------------------------

class Home(object):
    def __init__(self, employee_id, channel, token):
        self.employee_id, self.channel, self.token = employee_id, channel, token


class RelayClient(object):
    def __init__(self, tenant, homes, transport, state):
        self.tenant, self.homes, self.transport, self.state = tenant, homes, transport, state
        self.report = []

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
        return cls(cfg["tenant"], homes, transport or HttpTransport(cfg["server"]), State(cfg["state"]))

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
        self.report = []
        for home in self.homes:
            self.inbound(home)
            self.outbound(home)
            self.poll(home)
        self.state.save()
        return self.report

    # -- outbound ------------------------------------------------------------------------------------------

    def outbound(self, home):
        hints = self.state.questions.get(home.employee_id) or {}
        for row in home.channel.pending():
            mid = row["message_id"]
            if row.get("kind") == "hop" or not EMPLOYEE_RE.match(row.get("to") or ""):
                self.note(home, "deferred", message_id=mid)   # hops and aliases: R4b
                continue
            if mid in self.state.inflight:
                continue
            claimed = home.channel.claim(mid)
            if not claimed or claimed.get("state") != "claimed":
                continue
            if claimed.get("sender") != home.employee_id:
                # (b): refused before any network call.
                home.channel.ack([{"v": 1, "message_id": mid, "outcome": "failed", "retryable": False,
                                   "detail": {"reason": "sender_mismatch"}}])
                self.note(home, "sender_mismatch", message_id=mid)
                continue
            env = envelope(claimed, hints.get(claimed.get("in_reply_to") or ""))
            try:
                status, body = self.transport.request("POST", "/v1/send", home.token, lines=[env])
            except TransportDown as exc:
                # The claim lapses and the row returns to pending; a resend is a duplicate on the server.
                self.note(home, "send_down", message_id=mid, reached=exc.reached)
                continue
            result = (body or {}).get("results", [{}])[0] if status == 200 else {}
            if result.get("result") in ("accepted", "duplicate"):
                self.state.inflight[mid] = {"home": home.employee_id}
                self.note(home, "sent", message_id=mid)
            else:
                error = result.get("error") or "http_%d" % status
                home.channel.ack([{"v": 1, "message_id": mid, "outcome": "failed",
                                   "retryable": bool(result.get("retry")), "detail": {"relay_error": error}}])
                self.note(home, "send_rejected", message_id=mid, error=error)

    def poll(self, home):
        ids = [mid for mid, item in sorted(self.state.inflight.items()) if item["home"] == home.employee_id]
        if not ids:
            return
        try:
            status, body = self.transport.request("GET", "/v1/status", home.token, query="ids=" + ",".join(ids))
        except TransportDown:
            return
        if status != 200:
            return
        for item in body.get("statuses") or []:
            mid, state = item.get("id"), item.get("state")
            if state == "acked":
                ack = {"v": 1, "message_id": mid, "outcome": "delivered",
                       "receipt": "relay:%s:%s" % (self.tenant, item.get("event_id"))}
            elif state in ("rejected", "expired", "unknown"):
                ack = {"v": 1, "message_id": mid, "outcome": "failed", "retryable": state == "unknown",
                       "detail": {"relay_state": state, "relay_error": item.get("error")}}
            else:
                continue   # stored/fetched: the recipient hasn't acked yet
            rows = home.channel.ack([ack])
            if rows and rows[0].get("result") in ("recorded", "duplicate"):
                self.state.inflight.pop(mid, None)
                self.note(home, "acked_" + ack["outcome"], message_id=mid)
            else:
                # e.g. the claim lapsed: drop it here; pending will list it again and the resend is a duplicate.
                self.state.inflight.pop(mid, None)
                self.note(home, "ack_refused", message_id=mid, rows=rows)

    # -- inbound -------------------------------------------------------------------------------------------

    def inbound(self, home):
        try:
            status, body = self.transport.request("GET", "/v1/inbox", home.token, query="limit=%d" % BATCH)
        except TransportDown:
            return
        if status != 200:
            return
        acks = []
        questions = self.state.questions.setdefault(home.employee_id, {})
        for env in body.get("envelopes") or []:
            if env.get("kind") == "hop":
                self.note(home, "deferred", envelope=env.get("id"))   # R4b
                continue
            line = self.feed_line(env)
            rows = home.channel.inbound([line])
            row = rows[0] if rows else {}
            code = (row.get("error") or {}).get("code")
            if row.get("result") == "rejected" and code == "invalid_state" and "question_id" in line:
                # The home won't take it as that question's answer: fed again as a plain message; the server
                # closes its row on our ack (§3). The channel says late_reply only when the question is closed
                # and the sender is its recipient; otherwise it is delivered uncorrelated.
                late = bool((row.get("error") or {}).get("late_reply"))
                line.pop("question_id")
                rows = home.channel.inbound([line])
                row = rows[0] if rows else {}
                code = (row.get("error") or {}).get("code")
                self.note(home, "late_reply" if late else "uncorrelated_reply", envelope=env["id"])
            if row.get("result") in ("accepted", "duplicate") and row.get("event_id"):
                acks.append({"id": env["id"], "result": row["result"], "event_id": row["event_id"]})
                if env.get("kind") == "question":
                    questions[row["event_id"]] = env["id"]
            elif row.get("result") == "rejected":
                acks.append({"id": env["id"], "result": "rejected",
                             "error": code if code and ERROR_RE.match(code) else "rejected"})
        if acks:
            try:
                self.transport.request("POST", "/v1/ack", home.token, lines=acks)
            except TransportDown:
                pass   # the inbox lists them again; feeding again is a duplicate (a)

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
