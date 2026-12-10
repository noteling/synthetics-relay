"""Claim C2b, relay side (Codex e3, 12-10): with claims_via set, a remote member's client claims its team-ask leg from
the asker (claim envelope, scope ask) BEFORE feeding it. granted -> fed; held_by -> left unacked and asked again;
final -> acked rejected ask_ended; an asker silent for claim_wait (or already known silent) -> fed, noted
claim_unconfirmed, so a sleeping asker host never freezes remote members. The asker's client answers through
channel ask-claim-in (synthetic feature ask_leg_claim)."""
import json
import os
import tempfile
import unittest
from datetime import datetime, timedelta, timezone

from relay.client import Home, RelayClient, State
from tests.helpers import A1, A2, A3, RelayCase, env, msg_id
from tests.test_client_unit import FakeChannel, FakeTransport
from tests.test_t2_team_ask import TEAM, TeamChannel, leg_env

UNTIL = "2026-12-10T08:30:00.000000Z"


def ask_claim_env(n, step="claim", frm=A2, to=A1, ref=None, **extra):
    claim = {"scope": "ask", "step": step, "ref": ref or msg_id(90)}
    if step == "claim":
        claim.update(project="synthetics", ask="ask-1")
    if step == "held_by":
        claim.update(holder=A3, until=UNTIL, state="claimed")
    if step == "final":
        claim.update(state="answered")
    claim.update(extra)
    return env(n, frm, to, kind="claim", body="", claim=claim)


class ServerAskClaimTest(RelayCase):
    def setUp(self):
        super(ServerAskClaimTest, self).setUp()
        self.t = self.tenant("Alpha")

    def result(self, envelope):
        res = self.send_ok(self.t[envelope["from"]], [envelope])["results"][0]
        return res["result"], res.get("error")

    def test_ask_scope_steps_are_accepted(self):
        for n, step in ((1, "claim"), (2, "granted"), (3, "held_by"), (4, "final")):
            frm, to = (A2, A1) if step == "claim" else (A1, A2)
            self.assertEqual(self.result(ask_claim_env(n, step, frm=frm, to=to)), ("accepted", None), step)

    def test_ask_scope_shapes_are_closed(self):
        bad = [ask_claim_env(1, project=""), ask_claim_env(2, k1="1" * 64),
               ask_claim_env(3, "final", frm=A1, to=A2, state="open"),
               ask_claim_env(4, "held_by", frm=A1, to=A2, state="followed_up"),
               env(5, A2, A1, kind="claim", body="", claim={"scope": "request", "step": "final", "ref": msg_id(90),
                                                              "state": "answered"}),
               # final exists only in scope ask, even with a held_by-shaped body
               env(6, A2, A1, kind="claim", body="", claim={"scope": "request", "step": "final", "ref": msg_id(90),
                                                              "holder": A3, "until": UNTIL, "state": "claimed"})]
        for envelope in bad:
            self.assertEqual(self.result(envelope), ("rejected", "bad_claim"), envelope["claim"])


class AskClaimChannel(TeamChannel):
    def __init__(self, employee_id, answer=None, **kw):
        kw.setdefault("features", TEAM | {"request_claim", "ask_leg_claim"})
        super(AskClaimChannel, self).__init__(employee_id, **kw)
        self.answer = answer or {"result": "granted", "lease_until": UNTIL}
        self.claims_in = []

    def ask_claim_in(self, items):
        self.claims_in.extend(items)
        return [dict(self.answer) for _ in items]

    def claims_via(self, employee):
        return {"claims_via": employee}

    def claims_out(self):
        return []


class Clock(object):
    def __init__(self):
        self.now = datetime(2026, 12, 10, 8, 0, tzinfo=timezone.utc)

    def __call__(self):
        return self.now


class ClientLegClaimTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="relay-c2b-")
        self.addCleanup(lambda: __import__("shutil").rmtree(self.dir, ignore_errors=True))
        self.state_path = os.path.join(self.dir, "state.json")
        self.clock = Clock()

    def client(self, channel, transport, me=A2, via=A3, wait=600):
        return RelayClient("tenant-x", [Home(me, channel, "tok")], transport, State(self.state_path),
                           clock=self.clock, claims_via=via, claim_wait=wait)

    def sent(self, transport):
        return [line for lines in transport.posted("/v1/send") for line in lines]

    def member(self, via=A3):
        channel = AskClaimChannel(A2, inbound_rows=[{"result": "accepted", "event_id": "event-leg"}])
        transport = FakeTransport([leg_env(90)])
        client = self.client(channel, transport, via=via)
        return channel, transport, client

    def answer(self, client, n, step, **extra):
        transport = FakeTransport([ask_claim_env(n, step, frm=A1, to=A2, **extra)])
        client.transport = transport
        return transport, client.run_once()

    def again(self, client):
        """The leg is listed again (its 60 s lease ran out)."""
        self.clock.now += timedelta(seconds=61)
        transport = FakeTransport([leg_env(90)])
        client.transport = transport
        return transport, client.run_once()

    # -- member side -------------------------------------------------------------------------------------------

    def test_without_claims_via_the_leg_is_fed_at_once(self):
        channel, transport, client = self.member(via=None)
        client.run_once()
        self.assertEqual(len(channel.fed), 1)
        self.assertEqual([s["kind"] for s in self.sent(transport)], [])

    def test_leg_is_claimed_before_it_is_fed(self):
        channel, transport, client = self.member()
        report = client.run_once()
        self.assertEqual(channel.fed, [])
        self.assertEqual(transport.posted("/v1/ack"), [])                 # left unacked
        (claim,) = self.sent(transport)
        self.assertEqual((claim["kind"], claim["from"], claim["to"], claim["body"]), ("claim", A2, A1, ""))
        self.assertEqual(claim["claim"], {"scope": "ask", "step": "claim", "ref": msg_id(90), "project": "synthetics",
                                          "ask": "ask-1"})
        self.assertIn("leg_claim_sent", [r["what"] for r in report])
        transport, _ = self.again(client)                                  # no answer yet: still waiting
        self.assertEqual((channel.fed, self.sent(transport)), ([], []))

    def test_granted_leg_is_fed_on_its_next_listing(self):
        channel, transport, client = self.member()
        client.run_once()
        acks, _ = self.answer(client, 5, "granted")
        self.assertEqual(acks.posted("/v1/ack"), [[{"id": msg_id(5), "result": "accepted"}]])
        transport, _ = self.again(client)
        self.assertEqual(len(channel.fed), 1)
        self.assertEqual(transport.posted("/v1/ack"), [[{"id": msg_id(90), "result": "accepted",
                                                         "event_id": "event-leg"}]])
        with open(self.state_path) as handle:
            self.assertEqual(json.load(handle)["leg_claims"], {})

    def test_h_held_leg_waits_then_is_asked_again_and_fed(self):
        # (h) a leg is held while the local member's lease is live, then fed after a pass.
        channel, transport, client = self.member()
        client.run_once()
        self.answer(client, 5, "held_by")
        transport, _ = self.again(client)                                  # 61 s: not yet due again
        self.assertEqual((channel.fed, self.sent(transport)), ([], []))
        self.clock.now += timedelta(seconds=60)                            # 2 min after the answer: asked again
        transport = FakeTransport([leg_env(90)])
        client.transport = transport
        client.run_once()
        (claim,) = self.sent(transport)
        self.assertEqual(claim["claim"]["step"], "claim")
        self.assertEqual(channel.fed, [])
        self.answer(client, 6, "granted")
        self.again(client)
        self.assertEqual(len(channel.fed), 1)

    def test_retry_ids_differ_so_the_relay_does_not_drop_them(self):
        channel, transport, client = self.member()
        client.run_once()
        first = self.sent(transport)[0]["id"]
        self.answer(client, 5, "held_by")
        self.clock.now += timedelta(seconds=121)
        transport = FakeTransport([leg_env(90)])
        client.transport = transport
        client.run_once()
        self.assertNotEqual(self.sent(transport)[0]["id"], first)

    def test_final_leg_is_acked_rejected_and_never_fed(self):
        channel, transport, client = self.member()
        client.run_once()
        self.answer(client, 5, "final")
        transport, report = self.again(client)
        self.assertEqual(channel.fed, [])
        self.assertEqual(transport.posted("/v1/ack"), [[{"id": msg_id(90), "result": "rejected",
                                                         "error": "ask_ended"}]])

    def test_silent_asker_feeds_the_leg_after_the_wait(self):
        channel, transport, client = self.member()
        client.run_once()
        self.clock.now += timedelta(seconds=600)
        transport = FakeTransport([leg_env(90)])
        client.transport = transport
        report = client.run_once()
        self.assertEqual(len(channel.fed), 1)
        self.assertIn("leg_claim_unconfirmed", [r["what"] for r in report])

    def test_known_silent_asker_feeds_new_legs_at_once_until_it_answers(self):
        channel, transport, client = self.member()
        client.run_once()
        self.clock.now += timedelta(seconds=600)
        client.transport = FakeTransport([leg_env(90)])
        client.run_once()                                                  # the asker is now known silent
        channel.inbound_rows = [{"result": "accepted", "event_id": "event-leg2"}]
        transport = FakeTransport([leg_env(91)])
        client.transport = transport
        report = client.run_once()
        self.assertEqual(len(channel.fed), 2)                              # fed at once
        self.assertEqual([s["claim"]["ref"] for s in self.sent(transport)], [msg_id(91)])   # still claimed
        self.assertIn("leg_claim_unconfirmed_silent", [r["what"] for r in report])

    def test_answer_from_anyone_but_the_asker_is_rejected(self):
        channel, transport, client = self.member()
        client.run_once()
        transport = FakeTransport([ask_claim_env(5, "granted", frm=A3, to=A2)])
        client.transport = transport
        client.run_once()
        self.assertEqual(transport.posted("/v1/ack"), [[{"id": msg_id(5), "result": "rejected",
                                                         "error": "not_asker"}]])
        self.again(client)
        self.assertEqual(channel.fed, [])

    def test_answer_for_an_unknown_leg_is_rejected(self):
        channel = AskClaimChannel(A2)
        transport = FakeTransport([ask_claim_env(5, "granted", frm=A1, to=A2)])
        self.client(channel, transport).run_once()
        self.assertEqual(transport.posted("/v1/ack"), [[{"id": msg_id(5), "result": "rejected",
                                                         "error": "unknown_claim"}]])

    def test_old_leg_claims_are_pruned(self):
        state = State(self.state_path)
        state.leg_claims = {"old": {"at": "2026-12-01T00:00:00.000000Z"}, "new": {"at": "2026-12-09T00:00:00.000000Z"}}
        state.prune(datetime(2026, 12, 10, 8, 0, tzinfo=timezone.utc))
        self.assertEqual(list(state.leg_claims), ["new"])

    # -- asker side ---------------------------------------------------------------------------------------------

    def asker(self, answer=None, features=None):
        kw = {"answer": answer}
        if features is not None:
            kw["features"] = features
        channel = AskClaimChannel(A1, **kw)
        transport = FakeTransport([ask_claim_env(4)])
        report = self.client(channel, transport, me=A1).run_once()
        return channel, transport, report

    def test_asker_notes_the_claim_and_answers_granted(self):
        channel, transport, _ = self.asker()
        self.assertEqual(channel.claims_in, [{"v": 1, "project": "synthetics", "ask": "ask-1", "member": A2}])
        (answer,) = self.sent(transport)
        self.assertEqual((answer["kind"], answer["from"], answer["to"], answer["body"]), ("claim", A1, A2, ""))
        self.assertEqual(answer["claim"], {"scope": "ask", "step": "granted", "ref": msg_id(90)})
        self.assertEqual(transport.posted("/v1/ack"), [[{"id": msg_id(4), "result": "accepted"}]])

    def test_asker_answers_held_by_with_the_holder(self):
        channel, transport, _ = self.asker({"result": "held_by", "held_by": {"employee": A3, "until": UNTIL}})
        self.assertEqual(self.sent(transport)[0]["claim"], {"scope": "ask", "step": "held_by", "ref": msg_id(90),
                                                            "holder": A3, "until": UNTIL, "state": "claimed"})

    def test_asker_answers_final(self):
        channel, transport, _ = self.asker({"result": "final", "state": "closed"})
        self.assertEqual(self.sent(transport)[0]["claim"], {"scope": "ask", "step": "final", "ref": msg_id(90),
                                                            "state": "closed"})

    def test_leg_not_recorded_yet_is_left_for_the_next_listing(self):
        channel, transport, _ = self.asker({"result": "rejected", "error": {"code": "invalid_state",
                                                                            "reason": "no_leg"}})
        self.assertEqual((self.sent(transport), transport.posted("/v1/ack")), ([], []))

    def test_other_refusal_is_acked_rejected(self):
        channel, transport, _ = self.asker({"result": "rejected", "error": {"code": "unknown_message"}})
        self.assertEqual(transport.posted("/v1/ack"), [[{"id": msg_id(4), "result": "rejected",
                                                         "error": "unknown_message"}]])

    def test_asker_without_the_feature_rejects(self):
        channel, transport, _ = self.asker(features=TEAM | {"request_claim"})
        self.assertEqual(channel.claims_in, [])
        self.assertEqual(transport.posted("/v1/ack"), [[{"id": msg_id(4), "result": "rejected",
                                                         "error": "claim_unsupported"}]])


# ---- end to end: the real engine on two scratch hosts (SYNTHETIC_SRC with feature ask_leg_claim) ---------------

from tests import test_t2_team_ask as t2   # noqa: E402


def has_ask_leg_claim():
    if not t2.SRC:
        return False
    import subprocess
    import sys
    out = subprocess.run([sys.executable, "-c",
                          "from synthetics import channel; print('ask_leg_claim' in channel.FEATURES)"],
                         capture_output=True, text=True, env=dict(os.environ, PYTHONPATH=t2.SRC), timeout=60)
    return out.stdout.strip() == "True"


@unittest.skipUnless(has_ask_leg_claim(), "set SYNTHETIC_SRC to a noteling/synthetic build with channel feature "
                     "ask_leg_claim (claim C2b)")
class LegClaimEndToEnd(t2.TeamAskEndToEnd):
    """T2's two hosts (a asks, b is the remote member), with claims_via set on both clients."""

    # T2's own flows run in test_t2_team_ask without claims_via; here only the claim flows run.
    test_remote_member_answers_the_ask = None
    test_remote_member_passes_with_a_structured_pass = None
    test_ask_closed_on_the_asker_stands_the_remote_leg_down = None
    test_leg_the_relay_refuses_counts_as_leg_failed = None

    def client(self, name, remote):
        client = super(LegClaimEndToEnd, self).client(name, remote)
        client.claims_via = self.emp("a")
        return client

    def legs_in_b(self):
        return [e for e in self.syn("events", self.home("b")) if e.get("team_leg")]

    def test_leg_is_fed_only_after_the_asker_grants_the_claim(self):
        out = self.syn("ask", self.home("a"), body="Where does the relay key live?", key="k1")
        self.assertIn("leg_sent", self.passes("a")["a"])
        self.assertIn("leg_claim_sent", self.passes("b")["b"])
        self.assertEqual(self.legs_in_b(), [])                       # not fed before the claim is answered
        self.assertIn("leg_claim_granted", self.passes("a")["a"])
        state = self.syn("state", self.home("a"), ask=out["ask"])
        self.assertEqual((state["state"], state["holder"]), ("claimed", self.emp("b")))
        self.assertIn("leg_claim_answer_granted", self.passes("b")["b"])
        self.advance(seconds=61)                                     # the leg's relay lease runs out
        self.passes("b")
        (leg,) = self.legs_in_b()
        self.assertEqual(leg["team_leg"]["ask"], out["ask"])
        self.syn("reply", self.home("b"), to=self.emp("a"), body="In the keychain.", key="r1", event=leg["id"])
        self.passes("b")
        self.passes("a")
        state = self.syn("state", self.home("a"), ask=out["ask"])
        self.assertEqual((state["state"], state["answer"]["by"]), ("answered", self.emp("b")))

    def test_ask_closed_before_the_claim_is_final_and_never_fed(self):
        out = self.syn("ask", self.home("a"), body="Anyone know?", key="k2")
        self.passes("a")
        self.passes("b")                                             # claim sent, leg unacked
        self.syn("close", self.home("a"), ask=out["ask"], key="c1")
        self.assertIn("leg_claim_final", self.passes("a")["a"])
        self.passes("b")                                             # the final answer is kept
        self.advance(seconds=61)
        self.assertIn("leg_claim_final", self.passes("b")["b"])      # the leg is acked rejected ask_ended
        self.assertEqual(self.legs_in_b(), [])
