"""P0 r1 S4: the acceptance fault hooks (relay/app.py FAULT_ENV) and the A1/A2 harness (scripts/acceptance.py).

The hooks exist so the harness can SIGKILL a copy between a commit and its response. They must be inert unless
`serve --insecure-dev` armed them, fire only after the transaction committed, list exactly what was committed,
and fire once per copy. The RelayCase classes here also run on Postgres via tests/test_http_postgres.py."""
import io
import json
import os
import shutil
import sys
import tempfile
import threading
import types
import unittest
from unittest import mock

from relay import app as app_mod
from relay import cli

from tests.helpers import A1, A2, RelayCase, bearer, call, env, msg_id

WAIT = 20.0


class FaultHookTest(RelayCase):
    def setUp(self):
        super(FaultHookTest, self).setUp()
        self.t = self.tenant("Alpha")
        self.dir = tempfile.mkdtemp(prefix="relay-s4-")
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.addCleanup(self.app.fault_release.set)    # never leave a request thread waiting
        self.marker = os.path.join(self.dir, "marker.json")

    def in_thread(self, method, path, token, body=b"", query=""):
        box = {}

        def target():
            box["resp"] = call(self.app, method, path, body, bearer(token), query=query)
        t = threading.Thread(target=target, daemon=True)
        t.start()
        return t, box

    def wait_marker(self):
        deadline = threading.Event()
        for _ in range(int(WAIT * 20)):
            if os.path.exists(self.marker):
                with open(self.marker, encoding="utf-8") as fh:
                    return json.load(fh)
            deadline.wait(0.05)
        self.fail("no marker within %d s" % WAIT)

    def test_hooks_are_off_by_default(self):
        self.assertEqual(self.app.faults, {})
        self.send_ok(self.t[A1], [env(1, A1, A2)])
        self.assertEqual([e["id"] for e in self.inbox(self.t[A2])["envelopes"]], [msg_id(1)])
        self.assertEqual(os.listdir(self.dir), [])

    def test_pickup_hook_waits_after_the_lease_is_committed_and_lists_the_leased_ids(self):
        self.send_ok(self.t[A1], [env(1, A1, A2), env(2, A1, A2)])
        self.app.faults = {"pickup": self.marker}
        t, box = self.in_thread("GET", "/v1/inbox", self.t[A2], query="limit=50")
        info = self.wait_marker()
        self.assertEqual(info["kind"], "pickup")
        self.assertEqual(info["ids"], [msg_id(1), msg_id(2)])
        self.assertEqual(info["pid"], os.getpid())
        self.assertEqual(info["copy_id"], self.app.copy_id)
        self.assertTrue(t.is_alive(), "the request must wait at the hook")
        # Committed: the sender already sees both leased (v1 wire name `fetched`) while the request still waits.
        states = [s["state"] for s in self.status(self.t[A1], [msg_id(1), msg_id(2)])["statuses"]]
        self.assertEqual(states, ["fetched", "fetched"])
        self.app.fault_release.set()
        t.join(WAIT)
        self.assertFalse(t.is_alive())
        self.assertEqual([e["id"] for e in box["resp"].json()["envelopes"]], [msg_id(1), msg_id(2)])

    def test_pickup_hook_fires_once_per_copy(self):
        self.send_ok(self.t[A1], [env(1, A1, A2)])
        self.app.faults = {"pickup": self.marker}
        t, _ = self.in_thread("GET", "/v1/inbox", self.t[A2])
        self.wait_marker()
        os.remove(self.marker)
        self.send_ok(self.t[A1], [env(2, A1, A2)])
        t2, box = self.in_thread("GET", "/v1/inbox", self.t[A2])
        t2.join(WAIT)
        self.assertFalse(t2.is_alive(), "a second pickup must not wait")
        self.assertEqual([e["id"] for e in box["resp"].json()["envelopes"]], [msg_id(2)])
        self.assertFalse(os.path.exists(self.marker))
        self.app.fault_release.set()
        t.join(WAIT)

    def test_an_empty_pickup_does_not_fire(self):
        self.app.faults = {"pickup": self.marker}
        self.assertEqual(self.inbox(self.t[A2])["envelopes"], [])
        self.assertFalse(os.path.exists(self.marker))
        self.send_ok(self.t[A1], [env(1, A1, A2)])
        t, _ = self.in_thread("GET", "/v1/inbox", self.t[A2])
        self.assertEqual(self.wait_marker()["ids"], [msg_id(1)])
        self.app.fault_release.set()
        t.join(WAIT)

    def test_send_hook_waits_after_commit_and_lists_only_accepted_ids(self):
        self.send_ok(self.t[A1], [env(1, A1, A2)])
        self.app.faults = {"send": self.marker}
        body = "".join(json.dumps(e) + "\n" for e in [env(1, A1, A2), env(2, A1, A2), env(3, A1, A2)])
        t, box = self.in_thread("POST", "/v1/send", self.t[A1], body=body)
        info = self.wait_marker()
        self.assertEqual(info["kind"], "send")
        self.assertEqual(info["ids"], [msg_id(2), msg_id(3)])     # 1 was a duplicate: nothing new committed
        self.assertTrue(t.is_alive())
        states = [s["state"] for s in self.status(self.t[A1], [msg_id(2), msg_id(3)])["statuses"]]
        self.assertEqual(states, ["stored", "stored"])
        self.app.fault_release.set()
        t.join(WAIT)
        self.assertEqual([r["result"] for r in box["resp"].json()["results"]], ["duplicate", "accepted", "accepted"])

    def test_a_send_that_commits_nothing_does_not_fire(self):
        self.app.faults = {"send": self.marker}
        resp = self.send(self.t[A1], [env(1, A1, A1)])        # no route A1 -> A1: rejected
        self.assertEqual(resp.json()["results"][0]["result"], "rejected")
        self.assertFalse(os.path.exists(self.marker))

    def test_the_pickup_hook_does_not_fire_on_send_and_the_reverse(self):
        self.app.faults = {"pickup": self.marker}
        self.send_ok(self.t[A1], [env(1, A1, A2)])
        self.assertFalse(os.path.exists(self.marker))
        self.app.faults = {"send": self.marker}
        self.assertEqual([e["id"] for e in self.inbox(self.t[A2])["envelopes"]], [msg_id(1)])
        self.assertFalse(os.path.exists(self.marker))


class ServeFaultEnvTest(unittest.TestCase):
    def setUp(self):
        self.data = tempfile.mkdtemp(prefix="relay-s4-serve-")
        self.addCleanup(shutil.rmtree, self.data, True)
        self.fresh = os.path.join(self.data, "fresh")

    def env(self, **kw):
        clean = {k: v for k, v in os.environ.items() if k not in dict(app_mod.FAULT_ENV).values()}
        clean.update(kw)
        return mock.patch.dict(os.environ, clean, clear=True)

    def test_serve_refuses_each_hook_without_insecure_dev_before_opening_storage(self):
        for var in ("RELAY_TEST_PAUSE_AFTER_PICKUP", "RELAY_TEST_PAUSE_AFTER_SEND"):
            with self.env(**{var: "/tmp/x"}), self.assertRaises(SystemExit) as cm:
                cli.main(["--data", self.fresh, "serve", "--public-url", "https://relay.example"],
                         out=io.StringIO(), stdin=io.StringIO())
            self.assertIn(var, str(cm.exception))
            self.assertIn("--insecure-dev", str(cm.exception))
            self.assertFalse(os.path.exists(self.fresh), var)

    def test_serve_with_insecure_dev_arms_the_hooks_it_was_given(self):
        served = []
        fake = types.ModuleType("waitress")
        fake.serve = lambda app, **kw: served.append(app)
        out = io.StringIO()
        with self.env(RELAY_TEST_PAUSE_AFTER_SEND="/tmp/m-send"), mock.patch.dict(sys.modules, {"waitress": fake}):
            cli.main(["--data", self.data, "serve", "--insecure-dev"], out=out, stdin=io.StringIO())
        self.assertEqual(len(served), 1)
        self.assertEqual(served[0].faults, {"send": "/tmp/m-send"})
        self.assertIn("fault hooks armed: send", out.getvalue())

    def test_serve_without_the_variables_arms_nothing(self):
        served = []
        fake = types.ModuleType("waitress")
        fake.serve = lambda app, **kw: served.append(app)
        out = io.StringIO()
        with self.env(), mock.patch.dict(sys.modules, {"waitress": fake}):
            cli.main(["--data", self.data, "serve", "--public-url", "https://relay.example"], out=out,
                     stdin=io.StringIO())
        self.assertEqual(served[0].faults, {})
        self.assertNotIn("fault hooks", out.getvalue())

    def test_make_app_never_reads_the_variables(self):
        with self.env(RELAY_TEST_PAUSE_AFTER_PICKUP="/tmp/m", RELAY_TEST_PAUSE_AFTER_SEND="/tmp/m"):
            a = app_mod.make_app(self.data)
        try:
            self.assertEqual(a.faults, {})
        finally:
            a.close()


class AcceptanceSmokeTest(unittest.TestCase):
    """A1 + A2 end to end at a small size: 3 real `serve` copies on a private cluster, one killed twice."""

    def test_small_acceptance_run_passes(self):
        from tests import pgcluster
        cluster = pgcluster.require()
        sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "scripts"))
        try:
            import acceptance
        finally:
            sys.path.pop(0)
        src = os.environ.get("SYNTHETIC_SRC")
        ok, report = acceptance.run(cluster, pairs=3, messages=90, copies=3, lease_s=3, timeout=180,
                                    synthetic_src=src)
        self.assertTrue(ok, json.dumps(report, indent=1, sort_keys=True)[:4000])
        self.assertGreater(report["A1"]["redeliveries"], 0)
        self.assertEqual(report["A1"]["states"], {"delivered": 90})
        self.assertTrue(all(report["A2"]["checks"].values()))
        sender = report["A2"]["sender"]
        if src:   # S5: the sender's side of A2 (final failed, one notice, never resent)
            self.assertTrue(sender["checks"] and all(sender["checks"].values()), sender)
            self.assertEqual((sender["outbox_state"], sender["notices"]), ("failed", 1), sender)
        else:
            self.assertEqual(sender, {"skipped": "no SYNTHETIC_SRC"})


if __name__ == "__main__":
    unittest.main()
