"""R4a client unit tests with a fake channel and transport (no Synthetics checkout needed). They cover the paths the
end-to-end tests can't reach: the channel's own stdout framing, an inbound reject, a home whose identity differs
from its config, a non-late invalid_state, one home's identity error, a hung channel, and the session variable."""
import json
import os
import sys
import tempfile
import unittest
from unittest import mock

from relay.client import Channel, ConfigError, Home, RelayClient, State
from tests.helpers import A1, A2, A3, msg_id, q_id

SEPARATORS = "line\u2028sep\u2029para\u0085next"


class FakeTransport(object):
    def __init__(self, inbox=None):
        self.inbox, self.calls = list(inbox or []), []

    def request(self, method, path, token, query="", lines=None):
        self.calls.append((method, path, token, lines))
        if path == "/v1/inbox":
            return 200, {"envelopes": self.inbox}
        if path == "/v1/status":
            return 200, {"statuses": []}
        return 200, {"results": [{"result": "accepted"} for _ in lines or []]}

    def posted(self, path):
        return [lines for (method, p, token, lines) in self.calls if method == "POST" and p == path]


class FakeChannel(object):
    def __init__(self, employee_id, inbound_rows=None, identity_error=None):
        self.employee_id, self.inbound_rows, self.identity_error = employee_id, list(inbound_rows or []), identity_error
        self.fed = []

    def identity(self):
        if self.identity_error:
            raise ConfigError(self.identity_error)
        return self.employee_id

    def pending(self):
        return []

    def inbound(self, items):
        self.fed.extend(items)
        return [self.inbound_rows.pop(0)] if self.inbound_rows else []

    def ack(self, items):
        return [{"result": "recorded"} for _ in items]


def envelope(n, kind="message", answers=None):
    env = {"v": 1, "id": msg_id(n), "kind": kind, "from": A2, "to": A1, "sent_at": "2026-12-03T12:00:00Z",
           "body": "hello"}
    if answers:
        env["answers"] = answers
    return env


class ClientUnit(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="relay-client-unit-")
        self.addCleanup(lambda: __import__("shutil").rmtree(self.dir, ignore_errors=True))

    def client(self, homes, transport):
        return RelayClient("tenant-x", homes, transport, State(os.path.join(self.dir, "state.json")))

    # -- L3: an inbound line the home rejects is acked rejected, with the channel's code -------------------------

    def test_inbound_reject_is_acked_rejected_with_the_code(self):
        channel = FakeChannel(A1, [{"result": "rejected", "error": {"code": "not_routed", "message": "no"}}])
        transport = FakeTransport([envelope(1)])
        self.client([Home(A1, channel, "tok")], transport).run_once()
        self.assertEqual(transport.posted("/v1/ack"), [[{"id": msg_id(1), "result": "rejected", "error": "not_routed"}]])

    # -- L4: a home whose identity isn't its configured employee is left out and never touched ---------------

    def test_pin_mismatch_leaves_the_home_out(self):
        good, bad = FakeChannel(A1), FakeChannel(A3)
        transport = FakeTransport([envelope(2)])
        client = self.client([Home(A1, good, "tok-1"), Home(A2, bad, "tok-2")], transport)
        pinned = client.pin()
        self.assertEqual([h.employee_id for h in pinned], [A1])
        self.assertIn(("pin_mismatch", A2, A3), [(r["what"], r["home"], r.get("identity")) for r in client.report])
        client.run_once()
        self.assertEqual([t for (m, p, t, l) in transport.calls if t == "tok-2"], [])
        self.assertEqual(bad.fed, [])

    # -- n4: one home's identity error leaves that home out; the others still run ----------------------------

    def test_identity_error_on_one_home_leaves_the_others(self):
        broken, good = FakeChannel(A2, identity_error="channel identity: auth_failed"), FakeChannel(A1)
        client = self.client([Home(A2, broken, "tok-2"), Home(A1, good, "tok-1")], FakeTransport())
        self.assertEqual([h.employee_id for h in client.pin()], [A1])
        self.assertIn("pin_failed", [r["what"] for r in client.report])

    # -- n1: the late_reply label comes from the channel's error.late_reply ---------------------------------------

    def reply_rejected(self, late):
        error = {"code": "invalid_state", "message": "Reply must come from ..."}
        if late:
            error["late_reply"] = True
        channel = FakeChannel(A1, [{"result": "rejected", "error": error},
                                   {"result": "accepted", "event_id": "event-" + "e" * 32}])
        transport = FakeTransport([envelope(3, answers=q_id(3))])
        report = self.client([Home(A1, channel, "tok")], transport).run_once()
        self.assertEqual(len(channel.fed), 2)
        self.assertNotIn("question_id", channel.fed[1])
        self.assertEqual(transport.posted("/v1/ack"),
                         [[{"id": msg_id(3), "result": "accepted", "event_id": "event-" + "e" * 32}]])
        return [r["what"] for r in report]

    def test_late_reply_label_when_the_channel_says_late(self):
        self.assertIn("late_reply", self.reply_rejected(late=True))

    def test_uncorrelated_reply_when_the_channel_does_not_say_late(self):
        whats = self.reply_rejected(late=False)
        self.assertNotIn("late_reply", whats)
        self.assertIn("uncorrelated_reply", whats)


class ChannelFraming(unittest.TestCase):
    """The real Channel class against a stand-in program (python -c), so no Synthetics checkout is needed."""

    def channel(self, code):
        # Extra argv (--home H channel CMD ...) lands in the stand-in's sys.argv and is ignored.
        return Channel("/nonexistent-home", "/nonexistent-key", argv=[sys.executable, "-c", code])

    # -- M1: the channel writes ensure_ascii=False; only "\n" ends a line ----------------------------------------

    def test_line_separators_inside_a_json_value_do_not_split_the_line(self):
        rows = [{"message_id": msg_id(1), "body": SEPARATORS}, {"message_id": msg_id(2), "body": "plain"}]
        code = ("import json, sys\nfor r in json.loads(sys.argv[1]):\n"
                "    sys.stdout.write(json.dumps(r, ensure_ascii=False) + '\\n')\n")
        channel = Channel("/nonexistent-home", "/nonexistent-key",
                          argv=[sys.executable, "-c", code, json.dumps(rows)])
        self.assertEqual(channel.pending(), rows)

    # -- n2: a hung channel is a ConfigError, not an uncaught TimeoutExpired -------------------------------------

    def test_hung_channel_is_a_config_error(self):
        channel = self.channel("import time; time.sleep(3)")
        channel.timeout = 0.5
        with self.assertRaises(ConfigError):
            channel.pending()

    # -- L1: the session variable is kept, so the channel's in_session refusal still applies ----------------------

    def test_session_variable_reaches_the_channel(self):
        code = "import json, os; print(json.dumps({'run': os.environ.get('SYNTHETICS_SESSION_RUN')}))"
        with mock.patch.dict(os.environ, {"SYNTHETICS_SESSION_RUN": "run-x"}):
            channel = self.channel(code)
            self.assertEqual(channel.pending(), [{"run": "run-x"}])


if __name__ == "__main__":
    unittest.main()
