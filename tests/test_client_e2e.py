"""R4a: relay-client end to end against the in-process relay and two (or three) scratch Synthetics homes, each a
separate "host" with its own token, channel key and client state. The homes are driven only through the channel
contract by the client; the test itself reads them through a subprocess (SYNTHETIC_SRC, a noteling/synthetic
checkout with relay R3, main b8258dd5 or later)."""
import json
import os
import subprocess
import sys
import unittest

from relay.client import Channel, Home, RelayClient, State, TransportDown
from tests.helpers import RelayCase, bearer, call

SRC = os.environ.get("SYNTHETIC_SRC")

SYN = r"""
import json, sys
from synthetics.store import Store
op, home, args = sys.argv[1], sys.argv[2], json.loads(sys.argv[3])
with Store(home) as s:
    if op == "init":
        s.initialize(args["name"], "tester"); out = s.identity()["id"]
    elif op == "send":
        out = s.message_send(args["to"], args["body"], key=args["key"], in_reply_to=args.get("in_reply_to"))
    elif op == "ask":
        w = s.work_put(title="needs an answer", key="w-" + args["key"])
        out = s.question_ask(args["to"], args["body"], work_id=w["id"], key=args["key"])
    elif op == "close":
        out = s.question_close(args["question_id"], "withdrawn")
    elif op == "message":
        out = s._get("messages", args["id"])
    elif op == "question":
        out = s._get("questions", args["id"])
    elif op == "events":
        out = [json.loads(r[0]) for r in s.db.execute("SELECT data FROM events ORDER BY seq")]
    elif op == "tamper_sender":
        m = s._get("messages", args["id"]); m["sender"] = args["sender"]
        s.db.execute("UPDATE messages SET data = ? WHERE id = ?", (json.dumps(m), m["id"])); s.db.commit(); out = m
print(json.dumps(out, default=str))
"""


class WsgiTransport(object):
    """The client's transport, served by the in-process relay app. `down` makes matching calls fail."""

    def __init__(self, case):
        self.case, self.calls, self.down = case, [], set()

    def request(self, method, path, token, query="", lines=None):
        self.calls.append((method, path))
        if (method, path) in self.down:
            self.down.discard((method, path))
            raise TransportDown("simulated", reached=True)
        body = "".join(json.dumps(item) + "\n" for item in lines) if lines is not None else b""
        resp = call(self.case.app, method, path, body, bearer(token), query=query)
        return resp.code, resp.json()


@unittest.skipUnless(SRC, "set SYNTHETIC_SRC to a noteling/synthetic checkout with relay R3 (b8258dd5+)")
class ClientEndToEnd(RelayCase):
    def setUp(self):
        super(ClientEndToEnd, self).setUp()
        self.env = {k: v for k, v in os.environ.items() if k != "SYNTHETICS_SESSION_RUN"}
        self.env["PYTHONPATH"] = SRC
        self.tenant_id = self.control.add_tenant("Pair")
        self.hosts = {}
        for name in ("a", "b", "c"):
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
        a, b, c = (self.hosts[n]["emp"] for n in "abc")
        for frm, to in ((a, b), (b, a), (c, a)):
            self.control.add_route(self.tenant_id, frm, to)
        for name, remote in (("a", (b, c)), ("b", (a,)), ("c", (a,))):
            host = self.hosts[name]
            args = ["channel", "register", "relay", "--source-prefix", "relay:", "--key-file", host["key"]]
            for emp in remote:
                args += ["--route", emp]
            out = self.cli(host["home"], *args)
            self.assertEqual(out.returncode, 0, out.stderr)
        self.transport = WsgiTransport(self)
        self.clients = {n: self.client(n) for n in "abc"}

    def cli(self, home, *args):
        return subprocess.run([sys.executable, "-m", "synthetics", "--home", home] + list(args),
                              capture_output=True, text=True, env=self.env, timeout=60)

    def syn(self, op, home, **args):
        out = subprocess.run([sys.executable, "-c", SYN, op, home, json.dumps(args)], capture_output=True, text=True,
                             env=self.env, timeout=60)
        self.assertEqual(out.returncode, 0, out.stderr)
        return json.loads(out.stdout)

    def client(self, name):
        host = self.hosts[name]
        channel = Channel(host["home"], host["key"], pythonpath=SRC)
        channel.env = dict(self.env)   # the tests pass their own env, without SYNTHETICS_SESSION_RUN (Vesper L1)
        client = RelayClient(self.tenant_id, [Home(host["emp"], channel, host["token"])], self.transport,
                             State(host["state"]))
        self.assertEqual(len(client.pin()), 1)
        return client

    def run_hosts(self, *names):
        return {n: self.clients[n].run_once() for n in names}

    def emp(self, name):
        return self.hosts[name]["emp"]

    def home(self, name):
        return self.hosts[name]["home"]

    def relay_state(self, name, message_id):
        return self.syn("message", self.home(name), id=message_id)["channel_states"]["relay"]

    def received(self, name, external_id):
        return [e for e in self.syn("events", self.home(name)) if e.get("external_id") == external_id]

    # -- message ------------------------------------------------------------------------------------------

    def test_message_end_to_end(self):
        sent = self.syn("send", self.home("a"), to=self.emp("b"), body="hello from A", key="m1")
        self.run_hosts("a")
        self.assertEqual(self.relay_state("a", sent["id"])["state"], "claimed")
        self.run_hosts("b")
        got = self.received("b", sent["id"])
        self.assertEqual(len(got), 1)
        event = got[0]
        self.assertEqual((event["sender"], event["source"]), (self.emp("a"), "relay:" + self.tenant_id))
        self.assertTrue(event["body"].endswith("\n---\n\nhello from A"), event["body"])
        self.assertIn("message-id: " + sent["id"], event["body"])
        self.run_hosts("a")
        state = self.relay_state("a", sent["id"])
        self.assertEqual(state["state"], "delivered")
        message = self.syn("message", self.home("a"), id=sent["id"])
        self.assertEqual(message["deliveries"][-1]["receipt"], "relay:%s:%s" % (self.tenant_id, event["id"]))

    def test_line_separators_in_bodies_both_ways(self):
        # The channel writes ensure_ascii=False: U+2028/U+2029/U+0085 must not split its stdout lines (Vesper M1).
        text = "one two three\u0085four"
        out = self.syn("send", self.home("a"), to=self.emp("b"), body="A says " + text, key="s1")
        self.run_hosts("a", "b", "a")
        got = self.received("b", out["id"])
        self.assertEqual(len(got), 1)
        self.assertTrue(got[0]["body"].endswith("A says " + text), got[0]["body"])
        self.assertEqual(self.relay_state("a", out["id"])["state"], "delivered")
        back = self.syn("send", self.home("b"), to=self.emp("a"), body="B says " + text, key="s2")
        self.run_hosts("b", "a", "b")
        got = self.received("a", back["id"])
        self.assertEqual(len(got), 1)
        self.assertTrue(got[0]["body"].endswith("B says " + text), got[0]["body"])
        self.assertEqual(self.relay_state("b", back["id"])["state"], "delivered")

    # -- question -> answer ---------------------------------------------------------------------------------

    def ask_and_deliver(self):
        asked = self.syn("ask", self.home("a"), to=self.emp("b"), body="ok?", key="q1")
        self.run_hosts("a", "b")
        got = self.received("b", asked["message_id"])
        self.assertEqual(len(got), 1)
        self.assertIn("question-id: " + asked["id"], got[0]["body"])
        return asked, got[0]

    def test_question_answer_is_correlated(self):
        asked, event = self.ask_and_deliver()
        reply = self.syn("send", self.home("b"), to=self.emp("a"), body="yes", key="r1", in_reply_to=event["id"])
        self.run_hosts("a", "b", "a")
        self.assertEqual(self.syn("question", self.home("a"), id=asked["id"])["status"], "answered")
        answer = self.received("a", reply["id"])
        self.assertEqual(len(answer), 1)
        self.assertEqual(answer[0].get("reply_to"), asked["id"])
        self.run_hosts("b")
        self.assertEqual(self.relay_state("b", reply["id"])["state"], "delivered")
        self.assertEqual(self.relay_state("a", asked["message_id"])["state"], "delivered")

    def test_late_reply_is_fed_plain_and_closes_the_server_row(self):
        asked, event = self.ask_and_deliver()
        self.syn("close", self.home("a"), question_id=asked["id"])
        first = self.syn("send", self.home("b"), to=self.emp("a"), body="late", key="r2", in_reply_to=event["id"])
        report = self.run_hosts("b", "a")
        self.assertIn("late_reply", [r["what"] for r in report["a"]])
        got = self.received("a", first["id"])
        self.assertEqual(len(got), 1)
        self.assertIsNone(got[0].get("reply_to"))
        self.assertEqual(self.syn("question", self.home("a"), id=asked["id"])["status"], "withdrawn")
        self.run_hosts("b")
        self.assertEqual(self.relay_state("b", first["id"])["state"], "delivered")
        second = self.syn("send", self.home("b"), to=self.emp("a"), body="again", key="r3", in_reply_to=event["id"])
        self.run_hosts("b")
        inbox = call(self.app, "GET", "/v1/inbox", headers=bearer(self.hosts["a"]["token"]), query="limit=50").json()
        mine = [e for e in inbox["envelopes"] if e["id"] == second["id"]]
        self.assertEqual(len(mine), 1)
        self.assertNotIn("answers", mine[0])     # the row closed on the first (late) reply's ack

    # -- invariant (a): same id fed twice -> one event ---------------------------------------------------------

    def test_redelivered_envelope_is_one_event(self):
        sent = self.syn("send", self.home("a"), to=self.emp("b"), body="once", key="m2")
        self.run_hosts("a")
        self.transport.down.add(("POST", "/v1/ack"))    # crash between inbound and ack
        self.run_hosts("b")
        self.assertEqual(len(self.received("b", sent["id"])), 1)
        self.run_hosts("a")                              # fetched but not acked: not delivered yet
        self.assertEqual(self.relay_state("a", sent["id"])["state"], "claimed")
        self.run_hosts("b")                              # the inbox lists it again; fed again
        self.assertEqual(len(self.received("b", sent["id"])), 1)
        self.run_hosts("a")
        self.assertEqual(self.relay_state("a", sent["id"])["state"], "delivered")

    # -- invariant (b): sender != home identity -> failed, no network call ------------------------------------

    def test_foreign_sender_is_failed_before_any_network_call(self):
        sent = self.syn("send", self.home("a"), to=self.emp("b"), body="forged", key="m3")
        self.syn("tamper_sender", self.home("a"), id=sent["id"], sender=self.emp("c"))
        self.transport.calls[:] = []
        report = self.run_hosts("a")
        self.assertIn("sender_mismatch", [r["what"] for r in report["a"]])
        self.assertNotIn(("POST", "/v1/send"), self.transport.calls)
        state = self.relay_state("a", sent["id"])
        self.assertEqual(state["state"], "failed")
        message = self.syn("message", self.home("a"), id=sent["id"])
        self.assertFalse(message["deliveries"][-1]["retryable"])
        self.run_hosts("b")
        self.assertEqual(self.received("b", sent["id"]), [])

    # -- invariant (d): no client can make a reply correlated --------------------------------------------------

    def test_answer_without_reverse_route_is_not_delivered_and_question_stays_open(self):
        asked, event = self.ask_and_deliver()
        self.control.remove_route(self.tenant_id, self.emp("b"), self.emp("a"))
        reply = self.syn("send", self.home("b"), to=self.emp("a"), body="yes", key="r4", in_reply_to=event["id"])
        report = self.run_hosts("b", "a")
        self.assertIn("send_rejected", [r["what"] for r in report["b"]])
        self.assertEqual(self.relay_state("b", reply["id"])["state"], "failed")
        self.assertEqual(self.received("a", reply["id"]), [])
        self.assertEqual(self.syn("question", self.home("a"), id=asked["id"])["status"], "open")

    def test_forged_hint_from_a_third_employee_is_a_plain_message(self):
        asked, event = self.ask_and_deliver()
        # C's own client state is forged to name A's question envelope as the thing C is answering.
        sent = self.syn("send", self.home("c"), to=self.emp("a"), body="I answer for B", key="f1",
                        in_reply_to="event-forged")
        self.clients["c"].state.questions[self.emp("c")] = {"event-forged": asked["message_id"]}
        self.run_hosts("c", "a")
        got = self.received("a", sent["id"])
        self.assertEqual(len(got), 1)
        self.assertIsNone(got[0].get("reply_to"))
        self.assertEqual(self.syn("question", self.home("a"), id=asked["id"])["status"], "open")
        # B's real answer still correlates afterwards.
        reply = self.syn("send", self.home("b"), to=self.emp("a"), body="yes", key="r5", in_reply_to=event["id"])
        self.run_hosts("b", "a")
        self.assertEqual(self.syn("question", self.home("a"), id=asked["id"])["status"], "answered")
        self.assertEqual(self.received("a", reply["id"])[0].get("reply_to"), asked["id"])


if __name__ == "__main__":
    unittest.main()
