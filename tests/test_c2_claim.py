"""Claim C2, relay side: a `claim` envelope carries a "who's on it" claim between two hosts (synthetic
docs/request-claims.md, C2). A follow-up on a host whose coordinator lives elsewhere waits in its home's outbox; the
client sends `claim` to the coordinator, which answers `granted` or `held_by`. The relay checks shape only. A claim
carries keys and IDs, never a body: the human's words never leave the host for a claim.

This file: the server schema and the ack rule (RelayCase); the client with a fake channel (claims_via, the claim
pass on a member host, claim-in on the coordinator, the answer back, the wait)."""
import os
import tempfile
import unittest
from datetime import datetime, timedelta, timezone

from relay.client import Home, RelayClient, State
from tests.helpers import A1, A2, A3, RelayCase, env, msg_id
from tests.test_client_unit import FakeChannel, FakeTransport

K1 = "1" * 64
K2 = "2" * 64
AT = "2026-12-10T08:00:00.000000Z"


def claim_env(n, step="claim", frm=A2, to=A1, **claim):
    body = {"scope": "request", "step": step, "ref": msg_id(80)}
    if step == "claim":
        body.update(k1=K1, k2=K2, at=AT)
    if step == "held_by":
        body.update(holder=A3, until=AT, state="claimed")
    body.update(claim)
    return env(n, frm, to, kind="claim", body="", claim={k: v for k, v in body.items() if v is not None})


class ServerClaimTest(RelayCase):
    def setUp(self):
        super(ServerClaimTest, self).setUp()
        self.t = self.tenant("Alpha")

    def result(self, envelope):
        res = self.send_ok(self.t[envelope["from"]], [envelope])["results"][0]
        return res["result"], res.get("error")

    def test_claim_steps_are_accepted_and_listed(self):
        self.assertEqual(self.result(claim_env(1)), ("accepted", None))
        self.assertEqual(self.result(claim_env(2, "claim", k2=None)), ("accepted", None))
        self.assertEqual(self.result(claim_env(3, "claim", k1=None)), ("accepted", None))
        self.assertEqual(self.result(claim_env(4, "granted", frm=A1, to=A2)), ("accepted", None))
        self.assertEqual(self.result(claim_env(5, "held_by", frm=A1, to=A2)), ("accepted", None))
        self.assertEqual(self.result(claim_env(6, "held_by", frm=A1, to=A2, state="followed_up")), ("accepted", None))
        got = self.inbox(self.t[A1])["envelopes"]
        self.assertEqual([(e["kind"], e["claim"]["step"]) for e in got],
                         [("claim", "claim"), ("claim", "claim"), ("claim", "claim")])
        self.assertEqual(got[0]["claim"], {"scope": "request", "step": "claim", "ref": msg_id(80), "k1": K1,
                                           "k2": K2, "at": AT})
        back = self.inbox(self.t[A2])["envelopes"]
        self.assertEqual([e["claim"]["step"] for e in back], ["granted", "held_by", "held_by"])

    def test_claim_shapes_are_closed(self):
        bad = [
            claim_env(1, k1=None, k2=None),                              # a claim needs a key
            claim_env(2, k1="1" * 63),                                   # keys are sha256 hex
            claim_env(3, k2="G" * 64),
            claim_env(4, at="2026-12-10 08:00"),                         # at is a relay timestamp
            claim_env(5, ref="env-1"),                                   # ref is a message id
            claim_env(6, scope="ask"),                                   # only request in C2a
            claim_env(7, step="release"),                                # unknown step
            claim_env(8, body="x"),                                      # unknown field
            claim_env(9, "granted", frm=A1, to=A2, k1=K1),               # keys only on claim
            claim_env(10, "held_by", frm=A1, to=A2, holder="employee-x"),
            claim_env(11, "held_by", frm=A1, to=A2, state="free"),
            claim_env(12, "held_by", frm=A1, to=A2, until=None),
            claim_env(13, "granted", frm=A1, to=A2, holder=A3),          # holder only on held_by
            dict(claim_env(14), claim=["claim"]),
            env(15, A2, A1, kind="claim", body=""),                     # claim kind needs claim
            env(16, A2, A1, claim={"scope": "request", "step": "granted", "ref": msg_id(80)}),  # only on kind claim
            claim_env(17, holder=A3),
        ]
        for envelope in bad:
            self.assertEqual(self.result(envelope), ("rejected", "bad_claim"), envelope["id"])

    def test_claim_body_is_empty(self):
        # The human's words never travel with a claim.
        self.assertEqual(self.result(dict(claim_env(1), body="Follow up with Acme")), ("rejected", "bad_claim"))

    def test_claim_carries_no_reply_hints(self):
        for n, key in ((1, "in_reply_to"), (2, "answers"), (3, "thread"), (4, "project")):
            self.assertEqual(self.result(dict(claim_env(n), **{key: msg_id(90)})), ("rejected", "bad_field"), key)

    def test_claim_needs_a_route_like_any_envelope(self):
        self.assertEqual(self.result(claim_env(1, frm=A3, to=A1)), ("rejected", "not_routed"))

    def ack_one(self, item):
        return self.ack(self.t[A1], [item])["results"][0]["result"]

    def test_claim_is_acked_without_an_event_id(self):
        self.send_ok(self.t[A2], [claim_env(1), claim_env(2)])
        self.inbox(self.t[A1])
        self.assertEqual(self.ack_one({"id": msg_id(1), "result": "accepted", "event_id": "event-1"}), "invalid")
        self.assertEqual(self.ack_one({"id": msg_id(2), "result": "accepted", "plain": True}), "invalid")
        self.assertEqual(self.ack_one({"id": msg_id(2), "result": "accepted"}), "ok")
        states = {s["id"]: s["state"] for s in self.status(self.t[A2], [msg_id(1), msg_id(2)])["statuses"]}
        self.assertEqual(states, {msg_id(1): "fetched", msg_id(2): "acked"})


# ---- client, fake channel -------------------------------------------------------------------------------------

CLAIM = FakeChannel.FEATURES | {"reconcile.routed_to", "reconcile.final", "request_claim"}
MID = "message-" + "b" * 32


class ClaimChannel(FakeChannel):
    def __init__(self, employee_id, held=None, claim_in=None, result="granted", **kw):
        kw.setdefault("features", CLAIM)
        super(ClaimChannel, self).__init__(employee_id, **kw)
        self.held = list(held or [])
        self.claim_in_answer = claim_in or {"result": "granted"}
        self.result = result
        self.vias, self.ins, self.results = [], [], []

    def claims_via(self, employee):
        self.vias.append(employee)
        return {"claims_via": employee}

    def claims_out(self):
        return list(self.held)

    def claim_in(self, items):
        self.ins.extend(items)
        return [dict(self.claim_in_answer, ref=i.get("ref")) for i in items]

    def claim_result(self, items):
        self.results.extend(items)
        return [{"result": self.result, "message_id": i["message_id"]} for i in items]


def held_line(mid=MID, **extra):
    return dict({"v": 1, "message_id": mid, "k1": K1, "k2": K2, "at": AT, "via": A1}, **extra)


class Clock(object):
    def __init__(self):
        self.now = datetime(2026, 12, 10, 8, 0, tzinfo=timezone.utc)

    def __call__(self):
        return self.now


class ClientClaimTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="relay-c2-")
        self.addCleanup(lambda: __import__("shutil").rmtree(self.dir, ignore_errors=True))
        self.state_path = os.path.join(self.dir, "state.json")
        self.clock = Clock()

    def client(self, channel, transport, me=A2, via=A1, wait=600):
        return RelayClient("tenant-x", [Home(me, channel, "tok")], transport, State(self.state_path),
                           clock=self.clock, claims_via=via, claim_wait=wait)

    def sent(self, transport):
        return [line for lines in transport.posted("/v1/send") for line in lines]

    # -- every home is told who coordinates -------------------------------------------------------------------

    def test_claims_via_is_passed_to_every_home_each_pass(self):
        channel = ClaimChannel(A2)
        self.client(channel, FakeTransport()).run_once()
        self.assertEqual(channel.vias, [A1])
        channel = ClaimChannel(A2)
        self.client(channel, FakeTransport(), via=None).run_once()
        self.assertEqual(channel.vias, [None])

    def test_a_home_without_the_feature_is_left_alone(self):
        channel = ClaimChannel(A2, held=[held_line()], features=FakeChannel.FEATURES)
        transport = FakeTransport()
        self.client(channel, transport).run_once()
        self.assertEqual((channel.vias, self.sent(transport)), ([], []))

    # -- member host ------------------------------------------------------------------------------------------

    def test_held_row_sends_one_claim_with_keys_and_no_body(self):
        channel, transport = ClaimChannel(A2, held=[held_line()]), FakeTransport()
        client = self.client(channel, transport)
        client.run_once()
        (sent,) = self.sent(transport)
        self.assertEqual((sent["kind"], sent["from"], sent["to"], sent["body"]), ("claim", A2, A1, ""))
        self.assertEqual(sent["claim"], {"scope": "request", "step": "claim", "ref": MID, "k1": K1, "k2": K2,
                                         "at": AT})
        client.run_once()   # still held, inside the wait: the claim is not sent again
        self.assertEqual(len(self.sent(transport)), 1)

    def test_claim_id_is_deterministic(self):
        t1, t2 = FakeTransport(), FakeTransport()
        self.client(ClaimChannel(A2, held=[held_line()]), t1).run_once()
        os.unlink(self.state_path)
        self.client(ClaimChannel(A2, held=[held_line()]), t2).run_once()
        self.assertEqual(self.sent(t1)[0]["id"], self.sent(t2)[0]["id"])

    def test_silent_coordinator_releases_the_row_unconfirmed_after_the_wait(self):
        channel = ClaimChannel(A2, held=[held_line()], result="released")
        client = self.client(channel, FakeTransport())
        client.run_once()
        self.clock.now += timedelta(seconds=599)
        client.run_once()
        self.assertEqual(channel.results, [])
        self.clock.now += timedelta(seconds=2)
        report = client.run_once()
        self.assertEqual(channel.results, [{"v": 1, "message_id": MID, "result": "unconfirmed"}])
        self.assertIn("claim_unconfirmed", [r["what"] for r in report])

    def test_d2_known_silent_coordinator_releases_new_rows_at_once_until_it_answers(self):
        # Codex's e1 condition: a coordinator that is down (a sleeping Mac) must not make every reply wait.
        channel = ClaimChannel(A2, held=[held_line()], result="released")
        transport = FakeTransport()
        client = self.client(channel, transport)
        client.run_once()
        self.clock.now += timedelta(seconds=601)
        client.run_once()                                   # the first row times out: the coordinator is now silent
        self.assertEqual(len(channel.results), 1)
        second = "message-" + "c" * 32
        channel.held, channel.results = [held_line(second)], []
        client = self.client(channel, transport)            # the silence survives a restart (client state file)
        report = client.run_once()
        self.assertEqual(channel.results, [{"v": 1, "message_id": second, "result": "unconfirmed"}])
        self.assertIn("claim_unconfirmed_silent", [r["what"] for r in report])
        self.assertEqual([s["claim"]["ref"] for s in self.sent(transport)], [MID, second])   # still claimed
        # The coordinator answers (late, for the released row): it is back, and the next row waits again.
        channel.held, channel.results = [], []
        client.transport = FakeTransport([claim_env(5, "granted", frm=A1, to=A2, ref=second)])
        report = client.run_once()
        self.assertIn("claim_coordinator_back", [r["what"] for r in report])
        third = "message-" + "d" * 32
        channel.held, channel.results = [held_line(third)], []
        client.transport = FakeTransport()
        client.run_once()
        self.assertEqual(channel.results, [])
        self.assertEqual([s["claim"]["ref"] for s in self.sent(client.transport)], [third])

    def test_an_answer_from_anyone_else_does_not_end_the_silence(self):
        channel = ClaimChannel(A2, held=[held_line()], result="released")
        client = self.client(channel, FakeTransport())
        client.run_once()
        self.clock.now += timedelta(seconds=601)
        client.run_once()
        channel.held = []
        client.transport = FakeTransport([claim_env(5, "granted", frm=A3, to=A2, ref=MID)])
        client.run_once()
        second = "message-" + "c" * 32
        channel.held, channel.results = [held_line(second)], []
        client.transport = FakeTransport()
        report = client.run_once()
        self.assertIn("claim_unconfirmed_silent", [r["what"] for r in report])

    def test_a_claim_the_relay_refuses_releases_the_row_at_once(self):
        from tests.test_t2_team_ask import SendRefusing
        channel = ClaimChannel(A2, held=[held_line()], result="released")
        report = self.client(channel, SendRefusing("not_routed")).run_once()
        self.assertEqual(channel.results, [{"v": 1, "message_id": MID, "result": "unconfirmed"}])
        self.assertIn("claim_refused", [r["what"] for r in report])

    def test_held_rows_with_no_coordinator_are_released(self):
        # claims_via removed from the config while rows wait: nothing would ever answer them.
        channel = ClaimChannel(A2, held=[held_line()], result="released")
        self.client(channel, FakeTransport(), via=None).run_once()
        self.assertEqual(channel.results, [{"v": 1, "message_id": MID, "result": "unconfirmed"}])

    def test_answer_granted_goes_to_claim_result_and_is_acked(self):
        channel = ClaimChannel(A2, held=[held_line()])
        client = self.client(channel, FakeTransport())
        client.run_once()
        answer = claim_env(5, "granted", frm=A1, to=A2, ref=MID)
        channel.held = []
        transport = FakeTransport([answer])
        client.transport = transport
        client.run_once()
        self.assertEqual(channel.results, [{"v": 1, "message_id": MID, "result": "granted"}])
        self.assertEqual(transport.posted("/v1/ack"), [[{"id": msg_id(5), "result": "accepted"}]])

    def test_answer_held_by_carries_the_holder(self):
        channel = ClaimChannel(A2, held=[held_line()], result="cancelled")
        client = self.client(channel, FakeTransport())
        client.run_once()
        channel.held = []
        client.transport = FakeTransport([claim_env(5, "held_by", frm=A1, to=A2, ref=MID)])
        client.run_once()
        self.assertEqual(channel.results, [{"v": 1, "message_id": MID, "result": "held_by",
                                            "held_by": {"employee": A3, "until": AT, "state": "claimed"}}])

    def test_answer_from_anyone_but_the_coordinator_is_rejected(self):
        channel = ClaimChannel(A2, held=[held_line()])
        client = self.client(channel, FakeTransport())
        client.run_once()
        transport = FakeTransport([claim_env(5, "granted", frm=A3, to=A2, ref=MID)])
        client.transport = transport
        client.run_once()
        self.assertEqual(channel.results, [])
        self.assertEqual(transport.posted("/v1/ack"), [[{"id": msg_id(5), "result": "rejected",
                                                         "error": "not_coordinator"}]])

    def test_answer_for_a_claim_this_client_never_sent_is_rejected(self):
        channel = ClaimChannel(A2)
        transport = FakeTransport([claim_env(5, "granted", frm=A1, to=A2, ref=MID)])
        self.client(channel, transport).run_once()
        self.assertEqual(channel.results, [])
        self.assertEqual(transport.posted("/v1/ack"), [[{"id": msg_id(5), "result": "rejected",
                                                         "error": "unknown_claim"}]])

    def test_answer_to_another_home_of_this_client_is_rejected(self):
        # The claim was sent for A2's row; an answer that reaches A3 (also served by this client) never settles it.
        sender, other = ClaimChannel(A2, held=[held_line()]), ClaimChannel(A3)
        client = RelayClient("tenant-x", [Home(A2, sender, "tok2"), Home(A3, other, "tok3")], FakeTransport(),
                             State(self.state_path), clock=self.clock, claims_via=A1)
        client.run_once()
        sender.held = []

        class ToA3(FakeTransport):
            def request(self, method, path, token, query="", lines=None):
                if path == "/v1/inbox" and token == "tok2":
                    self.calls.append((method, path, token, lines))
                    return 200, {"envelopes": []}
                return super(ToA3, self).request(method, path, token, query, lines)
        transport = ToA3([claim_env(5, "granted", frm=A1, to=A3, ref=MID)])
        client.transport = transport
        client.run_once()
        self.assertEqual((sender.results, other.results), ([], []))
        self.assertEqual(transport.posted("/v1/ack"), [[{"id": msg_id(5), "result": "rejected",
                                                         "error": "unknown_claim"}]])

    # -- coordinator ----------------------------------------------------------------------------------------------

    def test_coordinator_runs_claim_in_and_answers_the_claimant(self):
        channel = ClaimChannel(A1, claim_in={"result": "held_by",
                                             "held_by": {"employee": A3, "until": AT, "state": "followed_up"}})
        transport = FakeTransport([claim_env(4, frm=A2, to=A1)])
        self.client(channel, transport, me=A1, via=A1).run_once()
        self.assertEqual(channel.ins, [{"v": 1, "claimant": A2, "ref": msg_id(80), "k1": K1, "k2": K2, "at": AT}])
        (answer,) = self.sent(transport)
        self.assertEqual((answer["kind"], answer["from"], answer["to"], answer["body"]), ("claim", A1, A2, ""))
        self.assertEqual(answer["claim"], {"scope": "request", "step": "held_by", "ref": msg_id(80), "holder": A3,
                                           "until": AT, "state": "followed_up"})
        self.assertEqual(transport.posted("/v1/ack"), [[{"id": msg_id(4), "result": "accepted"}]])

    def test_granted_answer_and_its_id_is_deterministic(self):
        channel = ClaimChannel(A1)
        t1 = FakeTransport([claim_env(4, frm=A2, to=A1)])
        self.client(channel, t1, me=A1, via=A1).run_once()
        t2 = FakeTransport([claim_env(4, frm=A2, to=A1)])
        self.client(channel, t2, me=A1, via=A1).run_once()
        self.assertEqual(self.sent(t1)[0]["claim"], {"scope": "request", "step": "granted", "ref": msg_id(80)})
        self.assertEqual(self.sent(t1)[0]["id"], self.sent(t2)[0]["id"])

    def test_claim_to_a_home_that_is_not_the_coordinator_is_rejected(self):
        channel = ClaimChannel(A1)
        transport = FakeTransport([claim_env(4, frm=A2, to=A1)])
        self.client(channel, transport, me=A1, via=A3).run_once()
        self.assertEqual(channel.ins, [])
        self.assertEqual(transport.posted("/v1/ack"), [[{"id": msg_id(4), "result": "rejected",
                                                         "error": "not_coordinator"}]])

    def test_claim_in_refused_is_acked_rejected_with_its_code(self):
        channel = ClaimChannel(A1, claim_in={"result": "rejected", "error": {"code": "bad_line"}})
        transport = FakeTransport([claim_env(4, frm=A2, to=A1)])
        self.client(channel, transport, me=A1, via=A1).run_once()
        self.assertEqual(self.sent(transport), [])
        self.assertEqual(transport.posted("/v1/ack"), [[{"id": msg_id(4), "result": "rejected",
                                                         "error": "bad_line"}]])

    def test_home_without_the_feature_rejects_claim_unsupported(self):
        channel = ClaimChannel(A1, features=FakeChannel.FEATURES)
        transport = FakeTransport([claim_env(4, frm=A2, to=A1)])
        self.client(channel, transport, me=A1, via=A1).run_once()
        self.assertEqual(transport.posted("/v1/ack"), [[{"id": msg_id(4), "result": "rejected",
                                                         "error": "claim_unsupported"}]])


class ConfigTest(unittest.TestCase):
    def write(self, **cfg):
        import json
        d = tempfile.mkdtemp(prefix="relay-c2cfg-")
        self.addCleanup(lambda: __import__("shutil").rmtree(d, ignore_errors=True))
        path = os.path.join(d, "c.json")
        with open(path, "w") as handle:
            json.dump(dict({"server": "http://127.0.0.1:1", "tenant": "t", "state": os.path.join(d, "s.json"),
                            "homes": []}, **cfg), handle)
        return path

    def test_claims_via_and_wait_are_read_and_checked(self):
        from relay.client import ConfigError
        client = RelayClient.from_config(self.write(claims_via=A1, claim_wait_seconds=120))
        self.assertEqual((client.claims_via, client.claim_wait), (A1, 120))
        client = RelayClient.from_config(self.write())
        self.assertEqual((client.claims_via, client.claim_wait), (None, 600))
        for bad in ({"claims_via": "codex-manager"}, {"claim_wait_seconds": 5}, {"claim_wait_seconds": "600"},
                    {"claim_wait_seconds": True}):
            with self.assertRaises(ConfigError):
                RelayClient.from_config(self.write(**bad))


# ---- end to end: two scratch hosts, the real engine (SYNTHETIC_SRC with feature request_claim) ----------------

C2SYN = r"""
import json, sys
from synthetics import capture
from synthetics.store import Store
op, home, args = sys.argv[1], sys.argv[2], json.loads(sys.argv[3])
TG = b"g" * 64
HUMANS = {"version": 1, "default_human": "david", "senders": ["david"], "channel_prefixes": ["telegram:"],
          "secretary_prefixes": [], "operators": {"senders": [], "source_prefixes": []}}
with Store(home) as s:
    if op == "setup":
        capture.write_humans(s.home, HUMANS)
        s.channel_register("telegram", Store.credential_hash(TG), ["telegram:"], "test", routes=["david"])
        out = True
    elif op == "feed":
        out = s.feed("david", args["body"], source="telegram:1", external_id=args["ext"], credential=TG)
    elif op == "follow_up":
        run = s.run_begin(event_ids=[args["event"]])["id"]
        try:
            with Store(home, run_id=run) as bound:
                out = bound.message_send("david", args["body"], key=args["key"], in_reply_to=args["event"])
        except ValueError as exc:
            out = {"refused": str(exc), "held_by": getattr(exc, "held_by", None)}
        s.run_finish(run, "t")
    elif op == "telegram_pending":
        out = [m["message_id"] for m in s.channel_pending(TG)]
    elif op == "message":
        out = s._get("messages", args["id"])
    elif op == "events":
        out = [json.loads(r[0]) for r in s.db.execute("SELECT data FROM events ORDER BY seq")]
print(json.dumps(out, default=str))
"""


try:
    from tests.test_client_e2e import SRC, WsgiTransport
except ImportError:   # pragma: no cover
    SRC, WsgiTransport = None, None


def has_request_claim():
    if not SRC:
        return False
    import subprocess
    import sys
    out = subprocess.run([sys.executable, "-c",
                          "from synthetics import channel; print('request_claim' in channel.FEATURES)"],
                         capture_output=True, text=True, env=dict(os.environ, PYTHONPATH=SRC), timeout=60)
    return out.stdout.strip() == "True"


@unittest.skipUnless(has_request_claim(), "set SYNTHETIC_SRC to a noteling/synthetic build with channel feature "
                     "request_claim (claim C2)")
class ClaimEndToEnd(RelayCase):
    """Host a holds the coordinator; host b another employee. Both receive one Telegram message from david."""

    def setUp(self):
        super(ClaimEndToEnd, self).setUp()
        import subprocess
        import sys
        import json
        self.subprocess, self.sys, self.json = subprocess, sys, json
        self.env = {k: v for k, v in os.environ.items() if k != "SYNTHETICS_SESSION_RUN"}
        self.env["PYTHONPATH"] = SRC
        self.tenant_id = self.control.add_tenant("Pair")
        self.hosts = {}
        from tests.test_client_e2e import SYN
        for name in ("a", "b"):
            folder = os.path.join(self.data_dir, "host-" + name)
            os.makedirs(folder, mode=0o700)
            home = os.path.join(folder, "home")
            out = subprocess.run([sys.executable, "-c", SYN, "init", home, json.dumps({"name": name.upper()})],
                                 capture_output=True, text=True, env=self.env, timeout=60)
            self.assertEqual(out.returncode, 0, out.stderr)
            emp = json.loads(out.stdout)
            key = os.path.join(folder, "relay.key")
            with open(key, "w") as handle:
                handle.write(name * 40 + "\n")
            os.chmod(key, 0o600)
            self.hosts[name] = dict(home=home, emp=emp, key=key, state=os.path.join(folder, "state.json"),
                                    token=self.control.issue_token(self.tenant_id, "relay", emp, host="host-" + name))
            self.syn("setup", name)
        a, b = self.hosts["a"]["emp"], self.hosts["b"]["emp"]
        for frm, to in ((a, b), (b, a)):
            self.control.add_route(self.tenant_id, frm, to)
        for name, other in (("a", b), ("b", a)):
            host = self.hosts[name]
            out = subprocess.run([sys.executable, "-m", "synthetics", "--home", host["home"], "channel", "register",
                                  "relay", "--source-prefix", "relay:", "--key-file", host["key"], "--route", other],
                                 capture_output=True, text=True, env=self.env, timeout=60)
            self.assertEqual(out.returncode, 0, out.stderr)
        self.transport = WsgiTransport(self)
        self.clients = {n: self.client(n) for n in "ab"}
        self.run_hosts("a", "b")   # every home learns who coordinates before any request arrives

    def syn(self, op, name, **args):
        out = self.subprocess.run([self.sys.executable, "-c", C2SYN, op, self.hosts[name]["home"],
                                   self.json.dumps(args)], capture_output=True, text=True, env=self.env, timeout=60)
        self.assertEqual(out.returncode, 0, out.stderr)
        return self.json.loads(out.stdout)

    def client(self, name):
        from relay.client import Channel
        host = self.hosts[name]
        channel = Channel(host["home"], host["key"], pythonpath=SRC)
        channel.env = dict(self.env)
        client = RelayClient(self.tenant_id, [Home(host["emp"], channel, host["token"])], self.transport,
                             State(host["state"]), claims_via=self.hosts["a"]["emp"])
        client.clock = lambda: self.now
        self.assertEqual(len(client.pin()), 1)
        return client

    def run_hosts(self, *names):
        return {n: self.clients[n].run_once() for n in names}

    def both_receive(self, ext="tg-1"):
        return {n: self.syn("feed", n, body="Please send Acme the revised quote", ext=ext) for n in "ab"}

    def test_coordinator_first_remote_follow_up_is_cancelled_held_by(self):
        ev = self.both_receive()
        mine = self.syn("follow_up", "a", event=ev["a"]["id"], body="Sent Acme the quote.", key="fa")
        theirs = self.syn("follow_up", "b", event=ev["b"]["id"], body="On it, sending now.", key="fb")
        self.assertEqual(self.syn("telegram_pending", "a"), [mine["id"]])
        self.assertEqual(self.syn("telegram_pending", "b"), [])      # held: waits for the coordinator
        self.run_hosts("b", "a", "b")
        row = self.syn("message", "b", id=theirs["id"])
        self.assertEqual((row["cancelled"]["reason"], row["cancelled"]["holder"]), ("held_by", self.hosts["a"]["emp"]))
        self.assertEqual(self.syn("telegram_pending", "b"), [])
        self.assertEqual(self.syn("telegram_pending", "a"), [mine["id"]])
        notices = [e for e in self.syn("events", "b") if e.get("kind") == "claim_held"]
        self.assertEqual(len(notices), 1)

    def test_remote_first_is_granted_and_the_coordinator_is_refused(self):
        ev = self.both_receive()
        theirs = self.syn("follow_up", "b", event=ev["b"]["id"], body="On it, sending now.", key="fb")
        self.run_hosts("b", "a", "b")
        self.assertEqual(self.syn("telegram_pending", "b"), [theirs["id"]])
        mine = self.syn("follow_up", "a", event=ev["a"]["id"], body="Sent Acme the quote.", key="fa")
        self.assertIn("is on it", mine["refused"])
        self.assertEqual(mine["held_by"]["employee"], self.hosts["b"]["emp"])
        self.assertEqual(self.syn("telegram_pending", "a"), [])

    def test_claim_in_flight_while_the_coordinator_sends(self):
        ev = self.both_receive()
        theirs = self.syn("follow_up", "b", event=ev["b"]["id"], body="On it.", key="fb")
        self.run_hosts("b")                                           # B's claim is on the relay, not yet read
        mine = self.syn("follow_up", "a", event=ev["a"]["id"], body="Sent.", key="fa")
        self.assertEqual(self.syn("telegram_pending", "a"), [mine["id"]])
        self.run_hosts("a", "b")
        self.assertEqual(self.syn("message", "b", id=theirs["id"])["cancelled"]["reason"], "held_by")
        self.assertEqual(self.syn("telegram_pending", "b"), [])

    def test_silent_coordinator_releases_after_the_wait(self):
        ev = self.both_receive()
        theirs = self.syn("follow_up", "b", event=ev["b"]["id"], body="On it.", key="fb")
        self.run_hosts("b")
        self.now += timedelta(seconds=601)
        self.run_hosts("b")
        self.assertEqual(self.syn("telegram_pending", "b"), [theirs["id"]])
        row = self.syn("message", "b", id=theirs["id"])
        self.assertEqual(row["claim_unconfirmed"]["reason"], "coordinator_silent")
