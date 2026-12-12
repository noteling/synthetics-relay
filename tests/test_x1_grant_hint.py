"""Storage x1 (Codex GO event-bcfd4b16, x1d): when a host's `synthetics project push P --confirm` can't read P, the
engine refuses no_read_grant and names the owner's grant step as one exact line, projectpush.grant_hint. With
SYNTHETIC_SRC (the engine at the PROJECTS_PIN commit): that line parses in this CLI as `project grant` with the
given tenant, project and employee and mode write, so a renamed or reshaped command fails the build here."""
import shlex
import unittest

from relay import cli as relay_cli
from tests.helpers import A1
from tests.test_p3b_projects import engine


@unittest.skipUnless(engine(), "set SYNTHETIC_SRC to a noteling/synthetic checkout at the PROJECTS_PIN commit")
class GrantHintParses(unittest.TestCase):
    def setUp(self):
        from synthetics import projectpush
        self.assertTrue(hasattr(projectpush, "grant_hint"), "the engine at PROJECTS_PIN has no grant_hint (storage x1)")
        self.pp = projectpush

    def test_the_confirm_refusals_grant_line_is_this_clis_project_grant(self):
        for tenant, project, employee in (("t_0123456789abcdef", "ops-notes", A1), ("t x", "p", "e'1")):
            argv = shlex.split(self.pp.grant_hint(tenant, project, employee))
            self.assertEqual(argv[:3], ["python", "-m", "relay"])
            args = relay_cli.parser().parse_args(argv[3:])
            self.assertEqual(args.cmd_name, "project grant")
            self.assertIs(args.func, relay_cli.cmd_project_grant)
            self.assertEqual(args.pg_conninfo_file, "owner.conninfo")
            self.assertEqual((args.tenant, args.project, args.employee, args.mode), (tenant, project, employee, "write"))


if __name__ == "__main__":
    unittest.main()
