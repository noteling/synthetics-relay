"""Storage OSP (plan r0, Codex GO 12-11, rulings o1-o3 A, conditions c3-c4): the owner's project commands open a
project through the engine's public projectservice.open_server_project, and the relay names no private engine class.

Without Postgres: relay/ never names _ServerProject, _ServerCompany or _warranted. With SYNTHETIC_SRC (the engine at
the PROJECTS_PIN commit) and the private cluster (RELAY_TEST_PG_BIN): `project add` opens with create=True and every
other owner command with create=False, through the hook; the refusal texts stay the relay's own ("no such tenant",
"no project P (project add makes it)", "a project name"); an engine without the hook is refused by name. A project
import that leaves P with no grant at all says the grant step comes before the host's --confirm (o3(i), c4)."""
import re
import unittest
from pathlib import Path
from unittest import mock

from tests.helpers import A1, A2
from tests.test_p5a_project_import import Import

RELAY = Path(__file__).resolve().parent.parent / "relay"
GRANT_STEP = ("next, here: relay project grant %s %s EMPLOYEE write for each employee that works on it "
              "(no one can read it yet); then, on the host: synthetics project push %s --confirm FILE")


class NoPrivateNames(unittest.TestCase):
    def test_the_relay_names_no_private_engine_class(self):
        offenders = []
        for path in sorted(RELAY.rglob("*")):
            if path.suffix not in (".py", "") or not path.is_file():
                continue
            for n, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
                if line.lstrip().startswith("#"):
                    continue  # PROJECTS_PIN's history may name what was replaced
                if re.search(r"\b(_ServerProject|_ServerCompany|_warranted)\b", line):
                    offenders.append("%s:%d" % (path.relative_to(RELAY), n))
        self.assertEqual(offenders, [])


class OwnerHook(Import):
    def setUp(self):
        Import.setUp(self)
        self.svc = self.E["service"]
        self.assertTrue(hasattr(self.svc, "open_server_project"),
                        "the engine at PROJECTS_PIN has no open_server_project (storage OSP)")

    def hooked(self):
        return mock.patch.object(self.svc, "open_server_project", wraps=self.svc.open_server_project)

    def test_owner_commands_open_through_the_hook(self):
        with self.hooked() as hook:
            self.cli("project", "add", self.t, "p")
        self.assertEqual(hook.call_count, 1)
        self.assertEqual(hook.call_args.args[1:], (self.t, "p"))
        self.assertEqual(hook.call_args.kwargs, {"create": True})
        with self.hooked() as hook:
            self.cli("project", "grant", self.t, "p", A1, "write")
        self.assertEqual(hook.call_count, 1)
        self.assertEqual(hook.call_args.args[1:], (self.t, "p"))
        self.assertEqual(hook.call_args.kwargs, {"create": False})
        self.assertEqual(self.req("GET", "/v1/project/p/state", who=A1)[0], 200)

    def test_the_relays_refusal_texts_are_kept(self):
        self.refused("no project nope (project add makes it)", "project", "grant", self.t, "nope", A1, "write")
        self.refused("a project name", "project", "grant", self.t, "Bad", A1, "write")
        self.refused("a project name", "project", "add", self.t, "company")
        self.refused("no such tenant", "project", "add", "t_nosuchtenant00", "p")
        self.assertEqual(self.heads(), {})

    def test_an_engine_without_the_hook_is_refused_by_name(self):
        real = self.svc.open_server_project
        del self.svc.open_server_project
        try:
            self.refused("has no open_server_project", "project", "add", self.t, "p")
        finally:
            self.svc.open_server_project = real
        self.assertEqual(self.heads(), {})


class ImportHint(Import):
    def test_a_project_with_no_grant_names_the_grant_step(self):
        with self.host("q") as ps:
            ps.append([{"kind": "post", "body": {"topic": "open", "body": "no grant yet"}}], author=A2)
        out = self.imp(self.export("q.bundle", "q"), project="q")
        self.assertIn("\tgrants 0\t", out.splitlines()[0])
        self.assertEqual(out.splitlines()[1], GRANT_STEP % (self.t, "q", "q"))

    def test_a_granted_project_goes_straight_to_confirm(self):
        out = self.imp()
        self.assertEqual(out.splitlines()[1], "next, on the host: synthetics project push p --confirm FILE")
        self.assertNotIn("relay project grant", out)

    def test_the_hint_counts_the_projects_grants_not_the_bundles_new_ones(self):
        # A resume adds no grant (grants 0 on the line) but P already grants A1: no grant step.
        self.imp()
        with self.host() as ps:
            ps.append([{"kind": "post", "body": {"topic": "late", "body": "after the push"}}], author=A1)
        out = self.imp(self.export("later.bundle"), "--resume")
        self.assertIn("\tgrants 0\t", out.splitlines()[0])
        self.assertEqual(out.splitlines()[1], "next, on the host: synthetics project push p --confirm FILE")


if __name__ == "__main__":
    unittest.main()
