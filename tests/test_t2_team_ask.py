"""Team ask T2, relay side (Codex t1 R-a, 12-10): a team ask's member on another host gets a *leg* (a `message` with
`team_ask`), and answers, passes or is stood down with a `team` envelope (relay README). The asker's Synthetics
project log is the only truth: the relay checks shape only, the client carries legs and steps through the channel
contract (synthetic feature team_ask, docs/channel-contract.md §4.3).

Three layers: the server schema and ack rule (RelayCase, also on Postgres via test_http_postgres); the client with a
fake channel; and end to end on two scratch hosts (SYNTHETIC_SRC must be a synthetic build with feature team_ask)."""
import json
import os
import subprocess
import sys
import tempfile
import unittest

from relay.client import Channel, Home, RelayClient, State
from tests.helpers import A1, A2, A3, RelayCase, env, msg_id
from tests.test_client_e2e import SRC, WsgiTransport
from tests.test_client_unit import FakeChannel, FakeTransport

TEAM = FakeChannel.FEATURES | {"reconcile.routed_to", "reconcile.final", "team_ask"}


def leg_env(n, frm=A1, to=A2, **extra):
    return env(n, frm, to, body="Team ask: where is the key?", team_ask={"project": "synthetics", "ask": "ask-1"},
               **extra)


def team_env(n, step, leg=None, frm=A2, to=A1, body="", **extra):
    team = {"step": step, "project": "synthetics", "ask": "ask-1", "leg": leg or msg_id(90)}
    return env(n, frm, to, kind="team", body=body, team_ask=team, **extra)


# ---- server ---------------------------------------------------------------------------------------------------

class ServerTeamTest(RelayCase):
    def setUp(self):
        super(ServerTeamTest, self).setUp()
        self.t = self.tenant("Alpha")

    def result(self, envelope):
        res = self.send_ok(self.t[envelope["from"]], [envelope])["results"][0]
        return res["result"], res.get("error")

    def test_leg_is_a_message_carrying_team_ask(self):
        self.assertEqual(self.result(leg_env(1)), ("accepted", None))
        got = self.inbox(self.t[A2])["envelopes"]
        self.assertEqual([(e["kind"], e["team_ask"]) for e in got],
                         [("message", {"project": "synthetics", "ask": "ask-1"})])

    def test_team_steps_are_accepted_and_listed(self):
        for n, step in ((1, "answer"), (2, "pass")):
            self.assertEqual(self.result(team_env(n, step, body="x")), ("accepted", None))
        self.assertEqual(self.result(team_env(3, "handled", frm=A1, to=A2)), ("accepted", None))
        got = self.inbox(self.t[A1])["envelopes"]
        self.assertEqual([(e["kind"], e["team_ask"]["step"], e["team_ask"]["leg"]) for e in got],
                         [("team", "answer", msg_id(90)), ("team", "pass", msg_id(90))])

    def test_team_ask_shapes_are_closed(self):
        bad = [
            env(1, A1, A2, team_ask={"project": "p"}),                                         # leg without ask
            env(2, A1, A2, team_ask={"project": "p", "ask": "a", "step": "answer"}),           # step on a leg
            env(3, A1, A2, team_ask={"project": "", "ask": "a"}),                              # empty project
            env(4, A1, A2, team_ask={"project": "p", "ask": "a" * 201}),                       # too long
            env(5, A1, A2, team_ask=["p", "a"]),
            env(6, A1, A2, kind="question", team_ask={"project": "p", "ask": "a"}),            # not on a question
            env(7, A2, A1, kind="team", body=""),                                              # team needs team_ask
            team_env(8, "claim"),                                                              # unknown step
            dict(team_env(9, "answer"), team_ask={"step": "answer", "project": "p", "ask": "a", "leg": "env-1"}),
            dict(team_env(10, "answer"), team_ask={"step": "answer", "project": "p", "ask": "a"}),
            env(11, A1, A2, kind="question", team_ask={"step": "answer", "project": "p", "ask": "a", "leg": msg_id(90)}),
            env(12, A1, A2, body="", team_ask={"step": "handled", "project": "p", "ask": "a", "leg": msg_id(90)}),
        ]
        for envelope in bad:
            self.assertEqual(self.result(envelope), ("rejected", "bad_team_ask"), envelope["id"])

    def test_team_carries_no_reply_hints(self):
        for n, key in ((1, "in_reply_to"), (2, "answers")):
            self.assertEqual(self.result(dict(team_env(n, "answer"), **{key: msg_id(90)})), ("rejected", "bad_field"))

    def test_team_needs_a_route_like_any_envelope(self):
        self.assertEqual(self.result(team_env(1, "answer", frm=A3, to=A1)), ("rejected", "not_routed"))

    def ack_one(self, item):
        return self.ack(self.t[A1], [item])["results"][0]["result"]

    def test_team_ack_has_no_event_unless_fed_plain(self):
        for n in (1, 2, 3, 4):
            self.send_ok(self.t[A2], [team_env(n, "answer", body="x")])
        self.inbox(self.t[A1])
        self.assertEqual(self.ack_one({"id": msg_id(1), "result": "accepted", "event_id": "event-1"}), "invalid")
        self.assertEqual(self.ack_one({"id": msg_id(2), "result": "accepted", "plain": True}), "invalid")
        self.assertEqual(self.ack_one({"id": msg_id(3), "result": "accepted"}), "ok")
        self.assertEqual(self.ack_one({"id": msg_id(4), "result": "accepted", "event_id": "event-4", "plain": True}),
                         "ok")
        states = {s["id"]: (s["state"], s.get("event_id")) for s in
                  self.status(self.t[A2], [msg_id(n) for n in (1, 2, 3, 4)])["statuses"]}
        self.assertEqual(states[msg_id(3)], ("acked", None))
        self.assertEqual(states[msg_id(4)], ("acked", "event-4"))
        self.assertEqual(states[msg_id(1)][0], "fetched")

    def test_message_and_hop_ack_rules_unchanged(self):
        self.send_ok(self.t[A2], [env(1, A2, A1), env(2, A2, A1)])
        self.inbox(self.t[A1])
        self.assertEqual(self.ack_one({"id": msg_id(1), "result": "accepted"}), "invalid")
        self.assertEqual(self.ack_one({"id": msg_id(2), "result": "accepted", "event_id": "event-2"}), "ok")


# ---- client, fake channel -------------------------------------------------------------------------------------

class TeamChannel(FakeChannel):
    def __init__(self, employee_id, asks_out=None, leg_result="recorded", in_result="recorded", handled=None,
                 **kw):
        kw.setdefault("features", TEAM)
        super(TeamChannel, self).__init__(employee_id, **kw)
        self.asks_out_rows, self.leg_result, self.in_result = list(asks_out or []), leg_result, in_result
        self.handled_result = handled or {"result": "settled", "event_id": "event-leg"}
        self.asked, self.legs, self.ins, self.handled = [], [], [], []

    def asks_out(self, members):
        self.asked.append(list(members))
        return list(self.asks_out_rows)

    def ask_leg(self, items):
        self.legs.extend(items)
        return [{"result": self.leg_result} for _ in items]

    def ask_in(self, items):
        self.ins.extend(items)
        return [{"result": self.in_result} if isinstance(self.in_result, str) else dict(self.in_result)
                for _ in items]

    def leg_handled(self, source, external_id):
        self.handled.append((source, external_id))
        return dict(self.handled_result)


class SendRefusing(FakeTransport):
    def __init__(self, error="not_routed", retry=False, **kw):
        super(SendRefusing, self).__init__(**kw)
        self.error, self.retry = error, retry

    def request(self, method, path, token, query="", lines=None):
        if path == "/v1/send":
            self.calls.append((method, path, token, lines))
            return 200, {"results": [{"result": "rejected", "error": self.error, "retry": self.retry}]}
        return super(SendRefusing, self).request(method, path, token, query, lines)


def out_line(member=A2, **extra):
    return dict({"v": 1, "project": "synthetics", "ask": "ask-1", "member": member, "level": "normal",
                 "at": "2026-12-10T03:00:00.000000Z", "body": "Team ask ask-1: where is the key?"}, **extra)


class ClientTeamTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="relay-t2-")
        self.addCleanup(lambda: __import__("shutil").rmtree(self.dir, ignore_errors=True))
        self.state_path = os.path.join(self.dir, "state.json")

    def client(self, channel, transport, remote=(A2,), me=A1):
        return RelayClient("tenant-x", [Home(me, channel, "tok")], transport, State(self.state_path),
                           remote_members=list(remote))

    def sent(self, transport):
        return [line for lines in transport.posted("/v1/send") for line in lines]

    # -- asker: legs out ---------------------------------------------------------------------------------------

    def test_leg_is_sent_then_recorded_with_its_envelope(self):
        channel, transport = TeamChannel(A1, asks_out=[out_line()]), FakeTransport()
        report = self.client(channel, transport).run_once()
        self.assertEqual(channel.asked, [[A2]])
        (sent,) = self.sent(transport)
        self.assertEqual((sent["kind"], sent["to"], sent["from"], sent["team_ask"]),
                         ("message", A2, A1, {"project": "synthetics", "ask": "ask-1"}))
        self.assertEqual(sent["sent_at"], "2026-12-10T03:00:00.000000Z")
        self.assertNotIn("level", sent)
        self.assertEqual(channel.legs, [{"v": 1, "project": "synthetics", "ask": "ask-1", "member": A2,
                                         "envelope_id": sent["id"]}])
        self.assertIn("leg_sent", [r["what"] for r in report])
        with open(self.state_path) as handle:
            self.assertIn(sent["id"], json.load(handle)["legs"])

    def test_a_recorded_leg_survives_a_pass_that_dies(self):
        channel = TeamChannel(A1, asks_out=[out_line(), out_line(member=A3)])
        transport = FakeTransport()
        real = transport.request

        def request(method, path, token, query="", lines=None):
            if path == "/v1/send" and lines[0]["to"] == A3:
                raise RuntimeError("the pass dies after the first leg was recorded")
            return real(method, path, token, query, lines)
        transport.request = request
        with self.assertRaises(RuntimeError):
            self.client(channel, transport, remote=(A2, A3)).run_once()
        with open(self.state_path) as handle:
            legs = json.load(handle)["legs"]
        self.assertEqual([leg["member"] for leg in legs.values()], [A2])

    def test_leg_id_is_stable_so_a_resend_is_a_duplicate(self):
        ids = []
        for _ in range(2):
            channel, transport = TeamChannel(A1, asks_out=[out_line()]), FakeTransport()
            self.client(channel, transport).run_once()
            ids.append(self.sent(transport)[0]["id"])
        self.assertEqual(ids[0], ids[1])
        other = TeamChannel(A1, asks_out=[out_line(member=A3)])
        transport = FakeTransport()
        self.client(other, transport, remote=(A3,)).run_once()
        self.assertNotEqual(self.sent(transport)[0]["id"], ids[0])

    def test_background_level_travels(self):
        channel, transport = TeamChannel(A1, asks_out=[out_line(level="background")]), FakeTransport()
        self.client(channel, transport).run_once()
        self.assertEqual(self.sent(transport)[0]["level"], "background")

    def test_no_remote_members_or_no_feature_sends_nothing(self):
        for remote, features in (((), TEAM), ((A2,), TEAM - {"team_ask"})):
            channel, transport = TeamChannel(A1, asks_out=[out_line()], features=features), FakeTransport()
            self.client(channel, transport, remote=remote).run_once()
            self.assertEqual((channel.asked, self.sent(transport)), ([], []))

    def test_a_line_for_a_member_not_routed_is_never_sent(self):
        channel, transport = TeamChannel(A1, asks_out=[out_line(member=A3)]), FakeTransport()
        self.client(channel, transport).run_once()
        self.assertEqual((self.sent(transport), channel.legs), ([], []))

    def test_send_down_records_nothing(self):
        channel = TeamChannel(A1, asks_out=[out_line()])
        transport = FakeTransport()
        transport.request = self.down(transport.request)
        report = self.client(channel, transport).run_once()
        self.assertEqual(channel.legs, [])
        self.assertIn("leg_send_down", [r["what"] for r in report])

    @staticmethod
    def down(request):
        from relay.client import TransportDown

        def wrapped(method, path, token, query="", lines=None):
            if path == "/v1/send":
                raise TransportDown("lost", reached=True)
            return request(method, path, token, query, lines)
        return wrapped

    def test_retryable_refusal_is_down(self):
        channel, transport = TeamChannel(A1, asks_out=[out_line()]), SendRefusing("mailbox_full", retry=True)
        self.client(channel, transport).run_once()
        self.assertEqual((channel.legs, channel.ins), ([], []))

    def test_refused_leg_is_recorded_then_counted_leg_failed(self):
        channel, transport = TeamChannel(A1, asks_out=[out_line()]), SendRefusing("not_routed")
        self.client(channel, transport).run_once()
        self.assertEqual(len(channel.legs), 1)
        self.assertEqual(channel.ins, [{"v": 1, "project": "synthetics", "ask": "ask-1", "member": A2,
                                        "kind": "failed"}])
        with open(self.state_path) as handle:
            self.assertEqual(json.load(handle)["legs"], {})

    def test_final_leg_is_stood_down_at_once(self):
        channel, transport = TeamChannel(A1, asks_out=[out_line()], leg_result="final"), FakeTransport()
        self.client(channel, transport).run_once()
        leg, handled = self.sent(transport)
        self.assertEqual((handled["kind"], handled["team_ask"]["step"], handled["team_ask"]["leg"], handled["to"]),
                         ("team", "handled", leg["id"], A2))
        with open(self.state_path) as handle:
            self.assertEqual(json.load(handle)["legs"], {})

    def test_ended_leg_is_stood_down_then_marked_handled(self):
        line = {"v": 1, "project": "synthetics", "ask": "ask-1", "member": A2, "ended": "answered",
                "envelope": msg_id(90)}
        channel, transport = TeamChannel(A1, asks_out=[line]), FakeTransport()
        self.client(channel, transport).run_once()
        (handled,) = self.sent(transport)
        self.assertEqual((handled["kind"], handled["body"], handled["team_ask"]),
                         ("team", "", {"step": "handled", "project": "synthetics", "ask": "ask-1", "leg": msg_id(90)}))
        self.assertEqual(channel.legs, [{"v": 1, "project": "synthetics", "ask": "ask-1", "member": A2,
                                         "handled": True}])

    def test_ended_leg_not_marked_while_relay_down(self):
        line = {"v": 1, "project": "synthetics", "ask": "ask-1", "member": A2, "ended": "closed",
                "envelope": msg_id(90)}
        channel, transport = TeamChannel(A1, asks_out=[line]), FakeTransport()
        transport.request = self.down(transport.request)
        self.client(channel, transport).run_once()
        self.assertEqual(channel.legs, [])

    def poll_with(self, state):
        channel, transport = TeamChannel(A1, asks_out=[out_line()]), FakeTransport()
        self.client(channel, transport).run_once()
        env_id = self.sent(transport)[0]["id"]
        channel2 = TeamChannel(A1)
        transport2 = FakeTransport(statuses=[{"id": env_id, "state": state}])
        self.client(channel2, transport2).run_once()
        with open(self.state_path) as handle:
            return channel2, json.load(handle)["legs"], env_id

    def test_acked_leg_stops_polling(self):
        channel, legs, _ = self.poll_with("acked")
        self.assertEqual((channel.ins, legs), ([], {}))

    def test_expired_or_rejected_leg_is_leg_failed(self):
        for state in ("expired", "rejected"):
            os.path.exists(self.state_path) and os.unlink(self.state_path)
            channel, legs, _ = self.poll_with(state)
            self.assertEqual([i["kind"] for i in channel.ins], ["failed"], state)
            self.assertEqual(legs, {})

    def test_stored_leg_keeps_polling(self):
        channel, legs, env_id = self.poll_with("stored")
        self.assertEqual((channel.ins, list(legs)), ([], [env_id]))

    # -- asker: steps in ---------------------------------------------------------------------------------------

    def inbound(self, envelope, **kw):
        channel = TeamChannel(A1, **kw)
        transport = FakeTransport([envelope])
        report = self.client(channel, transport).run_once()
        return channel, transport.posted("/v1/ack"), report

    def test_answer_step_goes_to_ask_in_as_the_sending_member(self):
        channel, acks, _ = self.inbound(team_env(1, "answer", body="In the keychain."))
        self.assertEqual(channel.ins, [{"v": 1, "project": "synthetics", "ask": "ask-1", "member": A2,
                                        "kind": "answer", "body": "In the keychain."}])
        self.assertEqual(acks, [[{"id": msg_id(1), "result": "accepted"}]])
        self.assertEqual(channel.fed, [])

    def test_pass_step_carries_the_reason(self):
        channel, acks, _ = self.inbound(team_env(1, "pass", body="not my area"))
        self.assertEqual(channel.ins[0]["kind"], "pass")
        self.assertEqual(channel.ins[0]["reason"], "not my area")
        self.assertNotIn("body", channel.ins[0])
        self.assertEqual(acks, [[{"id": msg_id(1), "result": "accepted"}]])

    def test_late_answer_is_fed_as_a_plain_message(self):
        channel, acks, report = self.inbound(team_env(1, "answer", body="late text"), in_result="late",
                                             inbound_rows=[{"result": "accepted", "event_id": "event-9"}])
        self.assertEqual(len(channel.fed), 1)
        self.assertIn("late text", channel.fed[0]["body"])
        self.assertNotIn("question_id", channel.fed[0])
        self.assertEqual(acks, [[{"id": msg_id(1), "result": "accepted", "event_id": "event-9", "plain": True}]])
        self.assertIn("team_answer_late", [r["what"] for r in report])

    def test_late_pass_is_dropped(self):
        channel, acks, _ = self.inbound(team_env(1, "pass", body="nope"), in_result="late")
        self.assertEqual((channel.fed, acks), ([], [[{"id": msg_id(1), "result": "accepted"}]]))

    def test_ledger_refusal_is_acked_rejected_with_its_code(self):
        refusal = {"result": "rejected", "error": {"code": "invalid_state", "reason": "no_leg"}}
        channel, acks, _ = self.inbound(team_env(1, "answer", body="x"), in_result=refusal)
        self.assertEqual(acks, [[{"id": msg_id(1), "result": "rejected", "error": "invalid_state"}]])

    def test_home_without_feature_rejects_leg_and_step(self):
        for n, envelope in ((1, leg_env(1, frm=A2, to=A1)), (2, team_env(2, "answer"))):
            channel, acks, _ = self.inbound(envelope, features=TEAM - {"team_ask"})
            self.assertEqual(acks, [[{"id": msg_id(n), "result": "rejected", "error": "team_ask_unsupported"}]])
            self.assertEqual((channel.fed, channel.ins), ([], []))

    # -- member side -------------------------------------------------------------------------------------------

    def member(self, rows=None, inbox=(), me=A2, **kw):
        channel = TeamChannel(me, rows=rows or [], **kw)
        transport = FakeTransport(list(inbox))
        report = self.client(channel, transport, remote=(), me=me).run_once()
        return channel, transport, report

    def feed_leg(self):
        return self.member(inbox=[leg_env(90)], inbound_rows=[{"result": "accepted", "event_id": "event-leg"}])

    def test_leg_is_fed_with_team_ask_and_remembered(self):
        channel, transport, _ = self.feed_leg()
        self.assertEqual(channel.fed[0]["team_ask"], {"project": "synthetics", "ask": "ask-1", "asker": A1})
        self.assertNotIn("question_id", channel.fed[0])
        self.assertEqual(transport.posted("/v1/ack"), [[{"id": msg_id(90), "result": "accepted",
                                                         "event_id": "event-leg"}]])
        with open(self.state_path) as handle:
            self.assertEqual(json.load(handle)["legs_in"][A2]["event-leg"]["env"], msg_id(90))

    def reply_row(self, n, kind="message", to=A1, in_reply_to="event-leg", body="In the keychain."):
        return {"v": 1, "message_id": msg_id(n), "kind": kind, "question_id": None, "to": to, "body": body,
                "sender": A2, "created_at": "2026-12-10T03:05:00.000000Z", "in_reply_to": in_reply_to,
                "level": "normal", "state": "pending"}

    def test_reply_to_a_leg_goes_out_as_its_answer(self):
        self.feed_leg()
        channel, transport, _ = self.member(rows=[self.reply_row(1)])
        (sent,) = [line for lines in transport.posted("/v1/send") for line in lines]
        self.assertEqual((sent["id"], sent["kind"], sent["to"], sent["body"], sent["team_ask"]),
                         (msg_id(1), "team", A1, "In the keychain.",
                          {"step": "answer", "project": "synthetics", "ask": "ask-1", "leg": msg_id(90)}))
        self.assertNotIn("in_reply_to", sent)

    def test_team_pass_row_goes_out_as_a_pass(self):
        self.feed_leg()
        channel, transport, _ = self.member(rows=[self.reply_row(1, kind="team_pass", body="not my area")])
        (sent,) = [line for lines in transport.posted("/v1/send") for line in lines]
        self.assertEqual((sent["kind"], sent["team_ask"]["step"], sent["body"]), ("team", "pass", "not my area"))

    def test_team_pass_for_unknown_leg_is_failed_never_text(self):
        channel, transport, _ = self.member(rows=[self.reply_row(1, kind="team_pass", in_reply_to="event-x")])
        self.assertEqual(transport.posted("/v1/send"), [])
        self.assertEqual([(a["message_id"], a["outcome"], a["detail"]) for a in channel.acks],
                         [(msg_id(1), "failed", {"reason": "unknown_leg"})])

    def test_reply_to_someone_else_or_another_event_stays_a_message(self):
        self.feed_leg()
        channel, transport, _ = self.member(rows=[self.reply_row(1, to=A3), self.reply_row(2, in_reply_to="event-x")])
        kinds = [line["kind"] for lines in transport.posted("/v1/send") for line in lines]
        self.assertEqual(kinds, ["message", "message"])

    def test_handled_from_the_asker_settles_the_leg(self):
        self.feed_leg()
        channel, transport, report = self.member(inbox=[team_env(5, "handled", leg=msg_id(90), frm=A1, to=A2)])
        self.assertEqual(channel.handled, [("relay:tenant-x", msg_id(90))])
        self.assertEqual(transport.posted("/v1/ack"), [[{"id": msg_id(5), "result": "accepted"}]])
        self.assertIn("leg_settled", [r["what"] for r in report])

    def test_handled_from_anyone_else_or_for_unknown_leg_is_refused(self):
        self.feed_leg()
        for n, envelope in ((5, team_env(5, "handled", leg=msg_id(90), frm=A3, to=A2)),
                            (6, team_env(6, "handled", leg=msg_id(91), frm=A1, to=A2))):
            channel, transport, _ = self.member(inbox=[envelope])
            self.assertEqual(channel.handled, [])
            self.assertEqual(transport.posted("/v1/ack"), [[{"id": msg_id(n), "result": "rejected",
                                                             "error": "unknown_leg"}]])

    def test_handled_after_a_session_took_the_leg_is_late(self):
        self.feed_leg()
        channel, transport, report = self.member(inbox=[team_env(5, "handled", leg=msg_id(90), frm=A1, to=A2)],
                                                 handled={"result": "late", "event_id": "event-leg"})
        self.assertEqual(transport.posted("/v1/ack"), [[{"id": msg_id(5), "result": "accepted"}]])
        self.assertIn("leg_late", [r["what"] for r in report])

    def test_sent_team_step_is_acked_delivered_without_an_event(self):
        self.feed_leg()
        self.member(rows=[self.reply_row(1)])
        channel = TeamChannel(A2)
        transport = FakeTransport(statuses=[{"id": msg_id(1), "state": "acked"}])
        self.client(channel, transport, remote=(), me=A2).run_once()
        self.assertEqual(channel.acks, [{"v": 1, "message_id": msg_id(1), "outcome": "delivered",
                                         "receipt": "relay:tenant-x:team:" + msg_id(1)}])

    def test_legs_in_are_pruned_with_hints(self):
        from datetime import datetime, timezone
        self.feed_leg()
        state = State(self.state_path)
        state.prune(datetime(2027, 1, 1, tzinfo=timezone.utc))
        self.assertEqual(state.legs_in[A2], {})

    def test_remote_members_config_must_be_employee_ids(self):
        from relay.client import ConfigError
        token = os.path.join(self.dir, "tok")
        with open(token, "w") as handle:
            handle.write("t\n")
        for remote, ok in (([A2], True), (["codex-manager"], False), ("x", False)):
            path = os.path.join(self.dir, "cfg.json")
            with open(path, "w") as handle:
                json.dump({"server": "http://127.0.0.1:1", "tenant": "t", "state": self.state_path,
                           "remote_members": remote, "homes": [{"home": self.dir, "employee_id": A1,
                                                                "key_file": token, "token_file": token}]}, handle)
            if ok:
                self.assertEqual(RelayClient.from_config(path).remote_members, [A2])
            else:
                with self.assertRaises(ConfigError):
                    RelayClient.from_config(path)


# ---- end to end: two scratch hosts --------------------------------------------------------------------------

SYN = r"""
import json, sys
from pathlib import Path
from synthetics import asks
from synthetics.mcp import Server
from synthetics.projects import ProjectStore
from synthetics.store import Store
op, home, args = sys.argv[1], sys.argv[2], json.loads(sys.argv[3])
def ps():
    return ProjectStore(Path(home).parent / "projects" / "synthetics" / "memory.sqlite3", "synthetics")
def call(s, name, a):
    run = s.run_begin(event_ids=[])["id"]
    bound = Store(s.home, run_id=run)
    try:
        return Server(bound, run_id=run).call(name, a)
    finally:
        bound.close(); s.run_finish(run, "t")
with Store(home) as s:
    if op == "init":
        s.initialize(args["name"], "tester"); out = s.identity()["id"]
    elif op == "project":
        with ps() as p:
            p.grant(s.identity()["id"], "post", by="operator")
            for m in args["members"]:
                p.grant(m, "write", by="operator")
        out = True
    elif op == "ask":
        w = s.work_put(title="needs an answer", status="ready")
        out = call(s, "team_ask", {"project": "synthetics", "body": args["body"], "key": args["key"],
                                   "work_id": w["id"]})
        out["work_id"] = w["id"]
    elif op == "close":
        out = call(s, "team_close", {"project": "synthetics", "ask": args["ask"], "reason": "found it",
                                     "key": args["key"]})
    elif op == "state":
        with ps() as p:
            out = p.state()["asks"][args["ask"]]
    elif op == "scan":
        asks.scan(s); out = s._get("questions", args["question_id"])
    elif op == "events":
        out = [json.loads(r[0]) for r in s.db.execute("SELECT data FROM events ORDER BY seq")]
    elif op == "processed":
        out = s.db.execute("SELECT processed_run FROM events WHERE id = ?", (args["id"],)).fetchone()[0]
    elif op == "reply":
        out = s.message_send(args["to"], args["body"], key=args["key"], in_reply_to=args["event"])
    elif op == "pass":
        out = call(s, "team_pass", {"event": args["event"], "reason": args["reason"], "key": args["key"]})
print(json.dumps(out, default=str))
"""


def has_team_ask():
    if not SRC:
        return False
    out = subprocess.run([sys.executable, "-c", "from synthetics import channel; print('team_ask' in channel.FEATURES)"],
                         capture_output=True, text=True, env=dict(os.environ, PYTHONPATH=SRC), timeout=60)
    return out.stdout.strip() == "True"


@unittest.skipUnless(has_team_ask(), "set SYNTHETIC_SRC to a noteling/synthetic build with channel feature team_ask")
class TeamAskEndToEnd(RelayCase):
    """Host a: the asker. Host b: a member whose home is on another host. The project lives on a only."""

    def setUp(self):
        super(TeamAskEndToEnd, self).setUp()
        self.env = {k: v for k, v in os.environ.items() if k != "SYNTHETICS_SESSION_RUN"}
        self.env["PYTHONPATH"] = SRC
        self.tenant_id = self.control.add_tenant("Pair")
        self.hosts = {}
        for name in ("a", "b"):
            folder = os.path.join(self.data_dir, "host-" + name)
            os.makedirs(folder, mode=0o700)
            home = os.path.join(folder, "home")
            emp = self.syn("init", home, name=name.upper())
            key = os.path.join(folder, "relay.key")
            with open(key, "w") as handle:
                handle.write(name * 40 + "\n")
            os.chmod(key, 0o600)
            self.hosts[name] = dict(home=home, emp=emp, key=key, state=os.path.join(folder, "state.json"),
                                    token=self.control.issue_token(self.tenant_id, "relay", emp, host="host-" + name))
        a, b = self.emp("a"), self.emp("b")
        self.control.add_route(self.tenant_id, a, b, both=True)
        for name, remote in (("a", b), ("b", a)):
            out = subprocess.run([sys.executable, "-m", "synthetics", "--home", self.home(name), "channel", "register",
                                  "relay", "--source-prefix", "relay:", "--key-file", self.hosts[name]["key"],
                                  "--route", remote], capture_output=True, text=True, env=self.env, timeout=60)
            self.assertEqual(out.returncode, 0, out.stderr)
        self.syn("project", self.home("a"), members=[b])
        self.transport = WsgiTransport(self)
        self.clients = {"a": self.client("a", remote=[b]), "b": self.client("b", remote=[])}

    def syn(self, op, home, **args):
        out = subprocess.run([sys.executable, "-c", SYN, op, home, json.dumps(args)], capture_output=True, text=True,
                             env=self.env, timeout=60)
        self.assertEqual(out.returncode, 0, out.stderr)
        return json.loads(out.stdout)

    def client(self, name, remote):
        host = self.hosts[name]
        channel = Channel(host["home"], host["key"], pythonpath=SRC)
        channel.env = dict(self.env)
        client = RelayClient(self.tenant_id, [Home(host["emp"], channel, host["token"])], self.transport,
                             State(host["state"]), remote_members=remote)
        client.clock = lambda: self.now
        self.assertEqual(len(client.pin()), 1)
        return client

    def emp(self, name):
        return self.hosts[name]["emp"]

    def home(self, name):
        return self.hosts[name]["home"]

    def passes(self, *names):
        return {n: [r["what"] for r in self.clients[n].run_once()] for n in names}

    def leg_event(self):
        legs = [e for e in self.syn("events", self.home("b")) if e.get("team_leg")]
        self.assertEqual(len(legs), 1, legs)
        return legs[0]

    def asked(self):
        out = self.syn("ask", self.home("a"), body="Where does the relay key live?", key="k1")
        self.assertEqual(self.passes("a")["a"].count("leg_sent"), 1)
        self.passes("b")
        return out

    def test_remote_member_answers_the_ask(self):
        out = self.asked()
        leg = self.leg_event()
        self.assertEqual(leg["team_leg"], {"project": "synthetics", "ask": out["ask"], "asker": self.emp("a")})
        self.assertIn("Where does the relay key live?", leg["body"])
        self.syn("reply", self.home("b"), to=self.emp("a"), body="In the keychain.", key="r1", event=leg["id"])
        self.passes("b")
        # one pass of a: the answer is recorded (inbound), then the ended ask's leg is stood down (after outbound)
        seen = self.passes("a")["a"]
        self.assertLess(seen.index("team_answer_recorded"), seen.index("leg_stood_down"))
        state = self.syn("state", self.home("a"), ask=out["ask"])
        self.assertEqual((state["state"], state["answer"]["by"], state["answer"]["body"]),
                         ("answered", self.emp("b"), "In the keychain."))
        self.assertTrue(state["legs"][self.emp("b")].get("handled"))
        q = self.syn("scan", self.home("a"), question_id=out["question_id"])
        self.assertEqual(q["status"], "answered")
        # b's leg event was never taken by a session (the test replied directly): the handled step consumes it
        self.assertIn("leg_settled", self.passes("b")["b"])
        self.assertIsNotNone(self.syn("processed", self.home("b"), id=leg["id"]))
        self.assertEqual(self.passes("a")["a"], [])     # nothing more to send

    def test_remote_member_passes_with_a_structured_pass(self):
        out = self.asked()
        leg = self.leg_event()
        self.syn("pass", self.home("b"), event=leg["id"], reason="not my area", key="p1")
        self.passes("b")
        self.assertIn("team_pass_recorded", self.passes("a")["a"])
        state = self.syn("state", self.home("a"), ask=out["ask"])
        self.assertIn((self.emp("b"), "not my area"), [(p["by"], p["reason"]) for p in state["passes"]])
        self.assertEqual(state["state"], "closed")   # b was the only member: nobody could answer

    def test_ask_closed_on_the_asker_stands_the_remote_leg_down(self):
        out = self.asked()
        leg = self.leg_event()
        self.syn("close", self.home("a"), ask=out["ask"], key="c1")
        self.assertIn("leg_stood_down", self.passes("a")["a"])
        self.assertIn("leg_settled", self.passes("b")["b"])
        self.assertIsNotNone(self.syn("processed", self.home("b"), id=leg["id"]))

    def test_leg_the_relay_refuses_counts_as_leg_failed(self):
        self.control.remove_route(self.tenant_id, self.emp("a"), self.emp("b"))
        out = self.syn("ask", self.home("a"), body="Anyone?", key="k2")
        self.assertIn("leg_failed", self.passes("a")["a"])
        state = self.syn("state", self.home("a"), ask=out["ask"])
        self.assertIn((self.emp("b"), "leg_failed"), [(p["by"], p["reason"]) for p in state["passes"]])


if __name__ == "__main__":
    unittest.main()
