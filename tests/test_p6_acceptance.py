"""Storage P6: acceptance PA1 (scripts/acceptance_projects.py) and its fault hook (relay/app.py, project_append).

Without Postgres: the harness's own rules (the seq check, scratch only, the scrubbed environment). With SYNTHETIC_SRC
and the private cluster (RELAY_TEST_PG_BIN): the project_append hook as pickup/send are tested in test_s4_faults (off
by default, fires after the commit with the committed ids, once per copy; never for a replay or a refusal), and one
small PA1 run, 4 employees x 20 operations with both kills, that must pass every check. SYNTHETIC_SRC must be a clean
git checkout at the PROJECTS_PIN commit for that run (its provenance check, c4)."""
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
from relay.projects import read_pin
from tests import test_p3b_projects as p3b
from tests import test_s4_faults as s4
from tests.helpers import A1, A3, RelayCase

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if os.path.join(ROOT, "scripts") not in sys.path:
    sys.path.insert(0, os.path.join(ROOT, "scripts"))
import acceptance_projects as pa1  # noqa: E402

WAIT = 20.0


class HarnessRulesTest(unittest.TestCase):
    def setUp(self):
        self.tmp = os.path.realpath(tempfile.mkdtemp(prefix="p6-rules-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_seq_check_needs_each_seq_once_from_one(self):
        self.assertTrue(pa1.seq_ok([3, 1, 2], 3))
        self.assertTrue(pa1.seq_ok([], 0))
        for seqs, head in (([1, 2, 2, 3], 3), ([1, 3], 3), ([2, 3], 3), ([1, 2, 3], 4), ([1, 2, 3, 4], 3)):
            self.assertFalse(pa1.seq_ok(seqs, head), (seqs, head))
        self.assertFalse(pa1.ids_unique(["pm-1", "pm-2", "pm-1"]))

    def test_scratch_accepts_only_paths_under_it(self):
        scratch = os.path.join(self.tmp, "s")
        os.mkdir(scratch)
        inside = [os.path.join(scratch, "hostA"), os.path.join(scratch, "hostA", "emp1")]
        self.assertTrue(pa1.check_scratch(scratch, inside[:1], inside[1:]))
        for roots, homes in (([self.tmp], []), ([], [os.path.join(self.tmp, "elsewhere")]), ([scratch], []),
                             ([os.path.join(scratch, "..", "x")], [])):
            with self.assertRaises(pa1.ScratchError):
                pa1.check_scratch(scratch, roots, homes)

    def test_scratch_refuses_a_symlink_out_and_any_synthetics_directory(self):
        scratch, outside = os.path.join(self.tmp, "s"), os.path.join(self.tmp, "live")
        os.mkdir(scratch)
        os.mkdir(outside)
        os.symlink(outside, os.path.join(scratch, "hostA"))
        with self.assertRaises(pa1.ScratchError):
            pa1.check_scratch(scratch, [os.path.join(scratch, "hostA")], [])
        live = os.path.join(self.tmp, ".synthetics", "s")
        os.makedirs(live)
        with self.assertRaises(pa1.ScratchError):
            pa1.check_scratch(live, [os.path.join(live, "hostA")], [])
        with self.assertRaises(pa1.ScratchError):
            pa1.check_scratch(scratch, [os.path.join(scratch, ".synthetics", "hostB")], [])

    def test_harness_refuses_to_start_outside_its_scratch(self):
        """c3: PA1 checks its roots and homes before it makes anything (no ctl directory, no database)."""
        scratch = os.path.join(self.tmp, "s")
        os.mkdir(scratch)
        os.symlink(self.tmp, os.path.join(scratch, "hostB"))
        with self.assertRaises(pa1.ScratchError):
            pa1.PA1(None, self.tmp, 1, 0, 1, 10, scratch, scratch)
        self.assertEqual(sorted(os.listdir(scratch)), ["hostB"])
        live = os.path.join(self.tmp, "x", ".synthetics", "pa1")
        os.makedirs(live)
        with self.assertRaises(pa1.ScratchError):
            pa1.PA1(None, self.tmp, 1, 0, 1, 10, live, live)
        self.assertEqual(os.listdir(live), [])

    def test_no_synthetics_variable_reaches_the_harness_or_its_processes(self):
        env = {"SYNTHETICS_HOME": "/live/home", "SYNTHETICS_SESSION_RUN": "run-1", "PATH": "/bin"}
        self.assertEqual(pa1.scrub_environment(env), ["SYNTHETICS_HOME", "SYNTHETICS_SESSION_RUN"])
        self.assertEqual(env, {"PATH": "/bin"})
        h = pa1.PA1.__new__(pa1.PA1)
        h.src = "/src"
        with mock.patch.dict(os.environ, {"SYNTHETICS_HOME": "/live/home", "RELAY_TEST_PAUSE_AFTER_PROJECT_APPEND":
                                          "/m"}):
            child = h.env()
        self.assertFalse([k for k in child if k.startswith("SYNTHETICS_")])
        self.assertNotIn("RELAY_TEST_PAUSE_AFTER_PROJECT_APPEND", child)
        self.assertEqual(child["PYTHONPATH"].split(os.pathsep), [pa1.ROOT, "/src"])

    def test_an_engine_that_is_no_git_checkout_stops_before_anything(self):
        """OSP (Codex 12-11, event-ccdb9b11): an archive export as SYNTHETIC_SRC stops with a clear message, not a
        provenance check that fails later on engine_commit None. A directory inside some other checkout (as an
        archive unpacked under a workspace repository) is no checkout of the engine either."""
        archive = os.path.join(self.tmp, "archive")
        os.makedirs(os.path.join(archive, "synthetics"))
        outer = os.path.join(self.tmp, "outer")
        os.makedirs(os.path.join(outer, "inner", "synthetics"))
        self.assertIsNotNone(pa1._git(outer, "init", "-q"))
        for src in (archive, os.path.join(outer, "inner")):
            with mock.patch.object(pa1, "use_engine", side_effect=AssertionError("engine used")) as use:
                with self.assertRaises(SystemExit) as cm:
                    pa1.main(["--synthetic-src", src])
            self.assertIn("is not a git checkout", str(cm.exception))
            self.assertIn(src, str(cm.exception))
            use.assert_not_called()

    def test_the_hook_is_one_of_the_fault_variables(self):
        self.assertEqual(dict(app_mod.FAULT_ENV)["project_append"], "RELAY_TEST_PAUSE_AFTER_PROJECT_APPEND")


class ServeProjectHookEnvTest(s4.ServeFaultEnvTest):
    """The new variable under serve's existing rules (s4's set-up and env helper; its own tests run there)."""

    def test_serve_refuses_the_project_hook_without_insecure_dev_before_opening_storage(self):
        var = "RELAY_TEST_PAUSE_AFTER_PROJECT_APPEND"
        # A fake waitress: a relay that does not refuse must fail this test, never start a real server.
        served = []
        fake = types.ModuleType("waitress")
        fake.serve = lambda app, **kw: served.append(app)
        with self.env(**{var: "/tmp/x"}), mock.patch.dict(sys.modules, {"waitress": fake}), \
                self.assertRaises(SystemExit) as cm:
            cli.main(["--data", self.fresh, "serve", "--public-url", "https://relay.example"],
                     out=io.StringIO(), stdin=io.StringIO())
        self.assertEqual(served, [])
        self.assertIn(var, str(cm.exception))
        self.assertIn("--insecure-dev", str(cm.exception))
        self.assertFalse(os.path.exists(self.fresh))

    def test_serve_with_insecure_dev_arms_the_project_hook(self):
        served = []
        fake = types.ModuleType("waitress")
        fake.serve = lambda app, **kw: served.append(app)
        out = io.StringIO()
        with self.env(RELAY_TEST_PAUSE_AFTER_PROJECT_APPEND="/tmp/m-p"), \
                mock.patch.dict(sys.modules, {"waitress": fake}):
            cli.main(["--data", self.data, "serve", "--insecure-dev"], out=out, stdin=io.StringIO())
        self.assertEqual(served[0].faults, {"project_append": "/tmp/m-p"})
        self.assertIn("fault hooks armed: project_append", out.getvalue())

    def test_make_app_never_reads_the_project_hook(self):
        with self.env(RELAY_TEST_PAUSE_AFTER_PROJECT_APPEND="/tmp/m"):
            a = app_mod.make_app(self.data)
        try:
            self.assertEqual(a.faults, {})
        finally:
            a.close()

    # s4's own tests are not run twice
    test_serve_refuses_each_hook_without_insecure_dev_before_opening_storage = None
    test_serve_with_insecure_dev_arms_the_hooks_it_was_given = None
    test_serve_without_the_variables_arms_nothing = None
    test_make_app_never_reads_the_variables = None


class ProjectAppendHookTest(RelayCase):
    """The hook on a relay serving project memory (Postgres, the engine at PROJECTS_PIN); p3b's set-up only."""

    backend = "postgres"
    _postgres = p3b.OnPostgres._postgres
    project = p3b.OnPostgres.project

    def setUp(self):
        self.E = p3b.engine()
        if self.E is None:
            self.skipTest("set SYNTHETIC_SRC to a noteling/synthetic checkout at the PROJECTS_PIN commit")
        RelayCase.setUp(self)
        self.ta = self.tenant("acme", routes=())
        self.ops = self.project(self.ta["tenant"], "p")
        self.ops.grant(A1, "write", by="op")
        self.ops.grant(A3, "read", by="op")
        self.dir = tempfile.mkdtemp(prefix="relay-p6-")
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.addCleanup(self.app.fault_release.set)    # never leave a request thread waiting
        self.marker = os.path.join(self.dir, "marker.json")

    def append(self, key, who=A1):
        return p3b.jcall(self.app, "POST", "/v1/project/p/append", self.ta[who], body={"batch": [p3b.post()],
                                                                                        "key": key})[:2]

    def in_thread(self, key, who=A1):
        box = {}

        def target():
            box["resp"] = self.append(key, who)
        t = threading.Thread(target=target, daemon=True)
        t.start()
        return t, box

    def armed_append(self, key, who=A1):
        """An append made while the hook is armed and must not fire: in a thread, so a hook that fires (and waits
        for release) fails the test instead of hanging it."""
        t, box = self.in_thread(key, who)
        t.join(WAIT)
        if t.is_alive():
            self.app.fault_release.set()
            t.join(WAIT)
            self.fail("append %s waited at the hook" % key)
        return box["resp"]

    def wait_marker(self):
        pause = threading.Event()
        for _ in range(int(WAIT * 20)):
            if os.path.exists(self.marker):
                with open(self.marker, encoding="utf-8") as fh:
                    return json.load(fh)
            pause.wait(0.05)
        self.fail("no marker within %d s" % WAIT)

    def stored_ids(self):
        with self.cluster.connect(self.db) as conn:
            return [r[0] for r in conn.execute("SELECT id FROM projects.entries WHERE tenant_id = %s AND project = "
                                               "'p' ORDER BY seq", (self.ta["tenant"],)).fetchall()]

    def test_hook_is_off_by_default(self):
        self.assertEqual(self.app.faults, {})
        status, out = self.append("k1")
        self.assertEqual((status, out["seq_to"]), (200, 1))
        self.assertEqual(os.listdir(self.dir), [])

    def test_hook_waits_after_the_append_commits_and_lists_the_committed_ids(self):
        self.app.faults = {"project_append": self.marker}
        t, box = self.in_thread("k1")
        info = self.wait_marker()
        self.assertEqual(info["kind"], "project_append")
        self.assertEqual(info["pid"], os.getpid())
        self.assertEqual(info["copy_id"], self.app.copy_id)
        self.assertTrue(t.is_alive(), "the request must wait at the hook")
        # Committed: the stored rows already hold exactly the marker's ids while the answer is held.
        self.assertEqual(self.stored_ids(), info["ids"])
        self.assertEqual(len(info["ids"]), 1)
        self.app.fault_release.set()
        t.join(WAIT)
        self.assertFalse(t.is_alive())
        self.assertEqual(box["resp"][0], 200)
        self.assertEqual(box["resp"][1]["ids"], info["ids"])

    def test_hook_fires_once_per_copy(self):
        self.app.faults = {"project_append": self.marker}
        t, _ = self.in_thread("k1")
        first = self.wait_marker()
        self.app.fault_release.set()
        t.join(WAIT)
        os.unlink(self.marker)
        status, out = self.armed_append("k2")
        self.assertEqual(status, 200)
        self.assertFalse(os.path.exists(self.marker))
        self.assertEqual(self.stored_ids(), first["ids"] + out["ids"])

    def test_a_keyed_replay_or_a_refusal_never_fires_it(self):
        self.assertEqual(self.append("k1")[0], 200)
        self.app.faults = {"project_append": self.marker}
        status, out = self.armed_append("k1")                # replay: nothing committed
        self.assertEqual((status, out.get("replayed")), (200, True))
        status, out = self.armed_append("k3", who=A3)        # A3 reads only: refused, nothing committed
        self.assertEqual((status, out["error"]), (403, "no_grant"))
        self.assertFalse(os.path.exists(self.marker))
        self.assertEqual(len(self.stored_ids()), 1)


class SmallRunTest(unittest.TestCase):
    """One PA1 run at 4 x 20 with both kills (the full 4 x 200 is the command line, for the evidence and the kit)."""

    report = None

    @classmethod
    def setUpClass(cls):
        if p3b.engine() is None:
            raise unittest.SkipTest("set SYNTHETIC_SRC to a noteling/synthetic checkout at the PROJECTS_PIN commit")
        from tests import pgcluster
        cluster = pgcluster.require()
        cls.ok, cls.report = pa1.run(cluster, p3b.SRC, appends=20, company_appends=3, timeout=600)

    def test_every_check_is_there_and_passes(self):
        checks = self.report["checks"]
        self.assertEqual(sorted(checks), sorted(pa1.CHECKS))
        self.assertEqual([k for k in pa1.CHECKS if not checks[k]], [],
                         json.dumps({k: self.report.get(k) for k in ("errors", "faults", "inflight", "coverage",
                                                                     "fold", "mention", "run_end", "revoke")},
                                    default=str)[:4000])
        self.assertTrue(self.ok)

    def test_each_kill_caught_an_append_in_flight(self):
        """c1: per kill, a key whose first attempt died with the copy, answered through the other copy with the
        marker's (committed) ids as a replay."""
        for kill in range(1, pa1.KILLS + 1):
            hits = [x for x in self.report["inflight"] if x["kill"] == kill and x["committed"] and x["same"]]
            self.assertTrue(hits, "kill %d caught nothing in flight" % kill)
            fault = [f for f in self.report["faults"] if f["kill"] == kill][0]
            self.assertGreaterEqual(min(fault["marker_seqs"]), fault["threshold"])
            self.assertGreater(fault["threshold"], 0)
            for x in hits:
                self.assertEqual((x["first"]["copy"], x["first"]["why"]), (1, "no answer"))
                self.assertEqual(x["answer"]["ids"], x["marker_ids"])
                self.assertEqual(x["stored_ids"]["ids"], x["marker_ids"])

    def test_coverage_cells(self):
        """c2: appends per copy, host, employee and kind, each above zero."""
        cov = self.report["coverage"]
        self.assertEqual(sorted(cov["copy"]), ["1", "2"])
        self.assertEqual(sorted(cov["kind"]), sorted(pa1.KINDS))
        self.assertEqual([(d, k) for d, cell in cov.items() for k, n in cell.items() if n <= 0], [])

    def test_claims_are_unkeyed_and_each_ask_ends_answered_by_its_member(self):
        """c2 for claims (Codex ruling B): sent as asks.claim sends it, with no key (no keys row holds a claim
        entry, observed in the stored rows); each ask has claim rows only by its named member and ends answered by
        that member with one ask_answer; no kill is proved on a claim."""
        claims = self.report["claims"]
        self.assertEqual(claims["asks"], 4 * (20 // 3))
        self.assertEqual(claims["failed"], [])
        self.assertGreaterEqual(claims["claim_rows"], claims["asks"])
        self.assertEqual(claims["claim_rows_stored_under_a_key"], 0)
        self.assertEqual([x for x in self.report["inflight"] if x["kind"] == "claim"], [])

    def test_provenance_names_the_pinned_engine(self):
        """c4: the engine commit and tree SYNTHETIC_SRC is, imported from there; the relay HEAD."""
        prov = self.report["provenance"]
        self.assertEqual(prov["engine_commit"], read_pin()[0])
        self.assertRegex(prov["engine_tree"] or "", r"^[0-9a-f]{40}$")
        self.assertRegex(prov["relay_head"], r"^([0-9a-f]{40}|unknown: .* is not a git checkout)")
        self.assertEqual(os.path.realpath(prov["engine_imported_from"]), os.path.realpath(p3b.SRC))


if __name__ == "__main__":
    unittest.main()
