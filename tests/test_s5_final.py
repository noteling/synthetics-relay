"""Relay P0 r1 S5 (issue #12), client side with a fake channel: a relay `expired` or `rejected` ends the outbox row
final `failed` with one notice to the sender (`channel reconcile --final`, synthetic feature `reconcile.final`), on
every path where the client learns it: reconcile of an uncertain row, the poll of a claimed one, and a send the relay
refused for good. `unknown` and retryable refusals stay retryable. A home whose Synthetics lacks the feature keeps
today's behaviour and is reported `reconcile_final_unsupported` once per pass."""
import os
import sys
import tempfile
import unittest

from relay.client import Channel, Home, RelayClient, State
from tests.helpers import A1, A2, msg_id
from tests.test_client_unit import FakeChannel, FakeTransport

FINAL = FakeChannel.FEATURES | {"reconcile.routed_to", "reconcile.final"}
OLD = FakeChannel.FEATURES | {"reconcile.routed_to"}


def row(n, kind="message"):
    return {"v": 1, "message_id": msg_id(n), "kind": kind, "question_id": None, "to": A2, "body": "hi",
            "sender": A1, "created_at": "2026-12-03T12:00:00.000000Z", "attempt": 0, "level": "normal",
            "state": "uncertain"}


class Refusing(FakeTransport):
    def __init__(self, error, retry):
        super(Refusing, self).__init__()
        self.error, self.retry = error, retry

    def request(self, method, path, token, query="", lines=None):
        if path == "/v1/send":
            self.calls.append((method, path, token, lines))
            return 200, {"results": [{"result": "rejected", "error": self.error, "retry": self.retry}]}
        return super(Refusing, self).request(method, path, token, query, lines)


class FinalTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="relay-s5-")
        self.addCleanup(lambda: __import__("shutil").rmtree(self.dir, ignore_errors=True))

    def client(self, homes, transport):
        return RelayClient("tenant-x", homes, transport, State(os.path.join(self.dir, "state.json")))

    def reconcile_pass(self, states, features=FINAL):
        """Uncertain rows 1..n whose relay status is states[i] (None: no status -> unknown)."""
        rows = [row(i + 1) for i in range(len(states))]
        channel = FakeChannel(A1, uncertain_rows=rows, features=features)
        statuses = [dict({"id": msg_id(i + 1)}, **st) for i, st in enumerate(states) if st is not None]
        report = self.client([Home(A1, channel, "tok")], FakeTransport(statuses=statuses)).run_once()
        return channel, report

    def finals(self, channel):
        return [(r["message_id"], r["outcome"], r["final"], r["note"]) for r in channel.reconciles]

    # -- reconcile of an uncertain row ---------------------------------------------------------------------

    def test_expired_is_reconciled_final_with_a_note(self):
        channel, report = self.reconcile_pass([{"state": "expired"}])
        self.assertEqual(self.finals(channel), [(msg_id(1), "failed", True, "relay expired")])
        done = [r for r in report if r["what"] == "reconciled_failed"]
        self.assertEqual([(r["message_id"], r["final"]) for r in done], [(msg_id(1), True)])

    def test_rejected_carries_the_relay_error(self):
        channel, _ = self.reconcile_pass([{"state": "rejected", "error": "wrong_recipient"}])
        self.assertEqual(self.finals(channel), [(msg_id(1), "failed", True, "relay rejected: wrong_recipient")])

    def test_unknown_stays_retryable(self):
        channel, report = self.reconcile_pass([None])
        self.assertEqual(self.finals(channel), [(msg_id(1), "failed", False, None)])
        self.assertNotIn("reconcile_final_unsupported", [r["what"] for r in report])

    def test_older_synthetics_keeps_todays_behaviour_and_says_so_once(self):
        channel, report = self.reconcile_pass([{"state": "expired"}, {"state": "rejected"}], features=OLD)
        self.assertEqual(self.finals(channel), [(msg_id(1), "failed", False, None), (msg_id(2), "failed", False, None)])
        whats = [r["what"] for r in report]
        self.assertEqual(whats.count("reconcile_final_unsupported"), 1, report)

    def test_refused_final_is_reported(self):
        rows = [row(1)]
        channel = FakeChannel(A1, uncertain_rows=rows, features=FINAL,
                              reconcile_result={"result": "rejected", "error": {"code": "invalid_state"}})
        report = self.client([Home(A1, channel, "tok")],
                             FakeTransport(statuses=[{"id": msg_id(1), "state": "expired"}])).run_once()
        self.assertIn("reconcile_refused", [r["what"] for r in report])

    # -- poll of a claimed (inflight) row --------------------------------------------------------------------

    def poll_pass(self, state, features=FINAL, error=None):
        channel = FakeChannel(A1, features=features)
        client = self.client([Home(A1, channel, "tok")],
                             FakeTransport(statuses=[{"id": msg_id(3), "state": state, "error": error}]))
        client.state.inflight[msg_id(3)] = {"home": A1, "claimed_at": "2026-12-03T12:00:00.000000Z",
                                            "kind": "message"}
        report = client.run_once()
        return channel, report

    def test_poll_expired_acks_failed_then_adds_the_notice(self):
        channel, report = self.poll_pass("expired")
        self.assertEqual([(a["outcome"], a["retryable"]) for a in channel.acks], [("failed", False)])
        self.assertEqual(self.finals(channel), [(msg_id(3), "failed", True, "relay expired")])

    def test_poll_rejected_on_older_synthetics_acks_only(self):
        channel, report = self.poll_pass("rejected", features=OLD, error="wrong_recipient")
        self.assertEqual([(a["outcome"], a["retryable"]) for a in channel.acks], [("failed", False)])
        self.assertEqual(channel.reconciles, [])
        self.assertEqual([r["what"] for r in report].count("reconcile_final_unsupported"), 1)

    def test_poll_unknown_is_retryable_and_not_final(self):
        channel = FakeChannel(A1, features=FINAL)
        client = self.client([Home(A1, channel, "tok")], FakeTransport(statuses=[]))
        client.state.inflight[msg_id(3)] = {"home": A1, "claimed_at": "2026-12-03T12:00:00.000000Z",
                                            "kind": "message"}
        client.run_once()
        self.assertEqual([(a["outcome"], a["retryable"]) for a in channel.acks], [("failed", True)])
        self.assertEqual(channel.reconciles, [])

    # -- a send the relay refused ------------------------------------------------------------------------

    def send_pass(self, retry, features=FINAL):
        pending = dict(row(4), state="pending")
        channel = FakeChannel(A1, rows=[pending], features=features)
        report = self.client([Home(A1, channel, "tok")], Refusing("no_route", retry)).run_once()
        return channel, report

    def test_send_refused_for_good_is_final_with_a_notice(self):
        channel, _ = self.send_pass(retry=False)
        self.assertEqual([(a["outcome"], a["retryable"]) for a in channel.acks], [("failed", False)])
        self.assertEqual(self.finals(channel), [(msg_id(4), "failed", True, "relay refused the send: no_route")])

    def test_send_refused_retryable_is_not_final(self):
        channel, _ = self.send_pass(retry=True)
        self.assertEqual([(a["outcome"], a["retryable"]) for a in channel.acks], [("failed", True)])
        self.assertEqual(channel.reconciles, [])


class ChannelArgv(unittest.TestCase):
    def test_reconcile_passes_final_and_note_only_when_given(self):
        code = "import json, sys; print(json.dumps({'result': 'recorded', 'argv': sys.argv[1:]}))"
        channel = Channel("/nonexistent-home", "/nonexistent-key", argv=[sys.executable, "-c", code])
        argv = channel.reconcile(msg_id(1), "failed", final=True, note="relay expired")["argv"]
        self.assertIn("--final", argv)
        self.assertEqual(argv[argv.index("--note") + 1], "relay expired")
        plain = channel.reconcile(msg_id(1), "failed")["argv"]
        self.assertNotIn("--final", plain)
        self.assertNotIn("--note", plain)


if __name__ == "__main__":
    unittest.main()
