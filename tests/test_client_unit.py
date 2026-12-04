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
    FEATURES = {"inbound.provider", "identity", "inbound.level", "hop", "ack.routed_to"}

    def __init__(self, employee_id, inbound_rows=None, identity_error=None, rows=None, features=None):
        self.employee_id, self.inbound_rows, self.identity_error = employee_id, list(inbound_rows or []), identity_error
        self.fed, self.rows, self.acks = [], list(rows or []), []
        self.feature_set = self.FEATURES if features is None else set(features)

    def features(self):
        return set(self.feature_set)

    def uncertain(self):
        return []

    def claim(self, message_id):
        row = next(r for r in self.rows if r["message_id"] == message_id)
        return dict(row, state="claimed")

    def identity(self):
        if self.identity_error:
            raise ConfigError(self.identity_error)
        return self.employee_id

    def pending(self, limit=50):
        return list(self.rows)

    def inbound(self, items):
        self.fed.extend(items)
        return [self.inbound_rows.pop(0)] if self.inbound_rows else []

    def ack(self, items):
        self.acks.extend(items)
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
        expected = {"id": msg_id(3), "result": "accepted", "event_id": "event-" + "e" * 32, "plain": True}
        if late:
            expected["late_reply"] = True
        self.assertEqual(transport.posted("/v1/ack"), [[expected]])   # Vesper R4a L2: the server learns it was plain
        return [r["what"] for r in report]

    def test_late_reply_label_when_the_channel_says_late(self):
        self.assertIn("late_reply", self.reply_rejected(late=True))

    def test_uncorrelated_reply_when_the_channel_does_not_say_late(self):
        whats = self.reply_rejected(late=False)
        self.assertNotIn("late_reply", whats)
        self.assertIn("uncorrelated_reply", whats)

    # -- R4b (c): an envelope for someone other than the pinned home is rejected, never fed ----------------------

    def test_envelope_for_another_employee_is_rejected_not_fed(self):
        channel = FakeChannel(A1)
        wrong = envelope(4)
        wrong["to"] = A3
        transport = FakeTransport([wrong])
        report = self.client([Home(A1, channel, "tok")], transport).run_once()
        self.assertEqual(channel.fed, [])
        self.assertEqual(transport.posted("/v1/ack"), [[{"id": msg_id(4), "result": "rejected",
                                                          "error": "wrong_recipient"}]])
        self.assertIn("wrong_recipient", [r["what"] for r in report])

    # -- R4b alias: a question by alias needs ack.routed_to; before R3 it is failed needs_routed_to ---------------

    def alias_row(self, kind="question"):
        row = {"v": 1, "message_id": msg_id(5), "kind": kind, "question_id": q_id(5) if kind == "question" else None,
               "to": "bee", "body": "by alias", "sender": A1, "created_at": "2026-12-03T12:00:00.000000Z",
               "attempt": 0, "level": "normal"}
        return row

    def test_alias_question_without_routed_to_feature_is_failed_needs_routed_to(self):
        channel = FakeChannel(A1, rows=[self.alias_row()], features={"identity", "hop"})
        transport = FakeTransport()
        client = self.client([Home(A1, channel, "tok")], transport)
        client.aliases = {"bee": A2}
        client.run_once()
        self.assertEqual(transport.posted("/v1/send"), [])
        self.assertEqual([(a["outcome"], a.get("retryable"), a.get("detail")) for a in channel.acks],
                         [("failed", False, {"reason": "needs_routed_to"})])

    def test_alias_message_is_sent_to_the_canonical_id(self):
        channel = FakeChannel(A1, rows=[self.alias_row(kind="message")], features={"identity"})
        transport = FakeTransport()
        client = self.client([Home(A1, channel, "tok")], transport)
        client.aliases = {"bee": A2}
        client.run_once()
        self.assertEqual([env["to"] for env in transport.posted("/v1/send")[0]], [A2])

    # -- R4b: a send that never reached the relay is failed retryable, not uncertain ---------------------------

    def test_refused_connection_is_failed_retryable(self):
        from relay.client import TransportDown

        class Refused(FakeTransport):
            def request(self, method, path, token, query="", lines=None):
                if path == "/v1/send":
                    raise TransportDown("refused", reached=False)
                return FakeTransport.request(self, method, path, token, query, lines)

        row = dict(self.alias_row(kind="message"), to=A2)
        channel = FakeChannel(A1, rows=[row])
        self.client([Home(A1, channel, "tok")], Refused()).run_once()
        self.assertEqual([(a["outcome"], a.get("retryable")) for a in channel.acks], [("failed", True)])

    # -- R4b n3: the question hint map is pruned ------------------------------------------------------------------

    def test_question_hints_older_than_the_relay_expiry_are_pruned(self):
        from datetime import datetime, timezone
        path = os.path.join(self.dir, "state.json")
        with open(path, "w") as handle:
            json.dump({"questions": {A1: {"event-old": {"env": msg_id(6), "at": "2026-11-20T00:00:00Z"},
                                          "event-legacy": msg_id(7),
                                          "event-new": {"env": msg_id(8), "at": "2026-12-03T11:00:00Z"}}}}, handle)
        client = RelayClient("tenant-x", [Home(A1, FakeChannel(A1), "tok")], FakeTransport(), State(path))
        client.clock = lambda: datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc)
        client.run_once()
        with open(path) as handle:
            kept = json.load(handle)["questions"][A1]
        self.assertEqual(sorted(kept), ["event-legacy", "event-new"])   # a legacy entry gets a time, not dropped
        self.assertEqual(kept["event-legacy"]["env"], msg_id(7))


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
