"""Storage P4b2 (ruling A): in company mode only the owner changes access, and a host re-checks a warrant here.

Without Postgres, with SYNTHETIC_SRC (the engine at the PROJECTS_PIN commit): every owner command the engine prints
when it refuses a session's grant, revoke or redaction on a host (authority.RELAY_OWNER plus COMPANY_OWNER_COMMANDS,
the exact string in its company_owner_only refusal) parses in this CLI as that command, so the two can't drift apart.
With the private cluster (RELAY_TEST_PG_BIN) as well: the owner's `project redact` empties a post's body and leaves a
tombstone by operator:relay-owner, moves redact_gen, and is refused for an unknown or already redacted entry, a blank
reason and the relay copies' login; POST /v1/company/recheck answers through the relay for the token's live run and
active chain, and refuses the rest.
"""
import shlex
import unittest

from relay import cli as relay_cli
from tests.helpers import A1, A2
from tests.test_p3b_projects import engine, post
from tests.test_p4b1_company import Company, exported_root


def owner_commands():
    """(RELAY_OWNER, COMPANY_OWNER_COMMANDS) of the engine at SYNTHETIC_SRC, or None without one."""
    if engine() is None:
        return None
    from synthetics import authority
    return authority.RELAY_OWNER, authority.COMPANY_OWNER_COMMANDS


@unittest.skipUnless(engine(), "set SYNTHETIC_SRC to a noteling/synthetic checkout at the PROJECTS_PIN commit")
class EngineCommandsParse(unittest.TestCase):
    FIELDS = {"tenant": "t_0123456789abcdef", "project": "ops-notes", "entry": "pm-0123456789abcdef0123456789abcdef",
              "employee": A1, "mode": "write"}

    def test_every_printed_command_parses_as_itself(self):
        prefix, commands = owner_commands()
        self.assertIn("project redact", commands)  # the command this PR adds; the engine's refusal names it
        self.assertEqual(sorted(commands), ["company grant", "company revoke", "project grant", "project redact"])
        for what, form in commands.items():
            argv = shlex.split(prefix + form.format(**self.FIELDS))
            self.assertEqual(argv[:3], ["python", "-m", "relay"], what)
            args = relay_cli.parser().parse_args(argv[3:])
            self.assertEqual(args.cmd_name, what)
            self.assertEqual(args.pg_conninfo_file, "owner.conninfo")
            for name, value in self.FIELDS.items():
                if "{%s}" % name in form:
                    self.assertEqual(getattr(args, name), value, (what, name))
            if what == "project redact":
                self.assertEqual(args.reason, "REASON")
                self.assertIs(args.func, relay_cli.cmd_project_redact)


class Redact(Company):
    def setUp(self):
        Company.setUp(self)
        self.cli("project", "add", self.t, "p")
        self.cli("project", "grant", self.t, "p", A1, "write")
        self.cli("project", "grant", self.t, "p", A2, "read")
        status, out = self.req("POST", "/v1/project/p/append", body={"batch": [post("keys", "the password is x")],
                                                                     "key": "k1"})
        self.assertEqual(status, 200, out)
        self.post_id = self.entries()[0]["id"]

    def entries(self, who=A2):
        status, page = self.req("GET", "/v1/project/p/entries", who=who, query="after=0")
        self.assertEqual(status, 200, page)
        return page["entries"]

    def heads(self):
        return self.req("GET", "/v1/project", who=A2)[1]["heads"]["p"]

    def test_the_owner_redacts_a_post(self):
        gen = self.heads()["redact_gen"]
        out = self.cli("project", "redact", self.t, "p", self.post_id, "--reason", "pasted a password")
        first, note = out.splitlines()
        self.assertRegex(first, r"^p\t%s\tredacted post\tsha256 [0-9a-f]{64}\tsize \d+$" % self.post_id)
        self.assertTrue(note.startswith("note\tCopies already fed into homes"), note)
        old, tomb = self.entries()
        self.assertEqual(old["id"], self.post_id)
        self.assertEqual((old["body"].get("body", ""), old["body"].get("redacted")), ("", True))
        self.assertEqual((tomb["kind"], tomb["author"]), ("redact", "operator:relay-owner"))
        self.assertEqual((tomb["body"]["target"], tomb["body"]["reason"], tomb["body"]["by"]),
                         (self.post_id, "pasted a password", "relay-owner"))
        self.assertNotIn("the password is x", repr(self.entries(who=A1)))
        self.assertEqual(self.heads()["head_seq"], 2)
        self.assertGreater(self.heads()["redact_gen"], gen)

    def test_refusals(self):
        cases = [((self.t, "p", "pm-" + "0" * 32, "--reason", "r"), "unknown_target"),
                 ((self.t, "nope", self.post_id, "--reason", "r"), "no project nope"),
                 (("t_nosuchtenant00", "p", self.post_id, "--reason", "r"), "no such tenant"),
                 ((self.t, "p", self.post_id, "--reason", "  "), "--reason says why"),
                 ((self.t, "p", self.post_id, "--reason", "a\nb"), "--reason says why")]
        for argv, text in cases:
            with self.assertRaises(SystemExit) as cm:
                self.cli("project", "redact", *argv)
            self.assertIn(text, str(cm.exception), argv)
        with self.assertRaises(SystemExit) as cm:  # argparse: --reason is required
            self.cli("project", "redact", self.t, "p", self.post_id)
        self.assertEqual(cm.exception.code, 2)
        with self.assertRaises(SystemExit) as cm:  # relay_app may not rewrite the log
            self.cli("project", "redact", self.t, "p", self.post_id, "--reason", "r", login="app")
        self.assertTrue(str(cm.exception).startswith("project redact: "), cm.exception)
        self.assertEqual(len(self.entries()), 1)
        self.assertEqual(self.entries()[0]["body"]["body"], "the password is x")
        self.cli("project", "redact", self.t, "p", self.post_id, "--reason", "r")
        with self.assertRaises(SystemExit) as cm:
            self.cli("project", "redact", self.t, "p", self.post_id, "--reason", "again")
        self.assertIn("already_redacted", str(cm.exception))
        self.assertEqual(len(self.entries()), 2)


class Recheck(Company):
    """b4 through the relay: the pinned engine's /v1/company/recheck, on the relay copies' login."""

    def setUp(self):
        Company.setUp(self)
        self.seeded()
        self.cli("company", "append-root", self.t, self.file("root.json", exported_root(A1)), "--by", "david")
        (self.root,) = self.req("GET", "/v1/company/state", who=A1)[1]["delegations"]
        self.assertEqual(self.req("POST", "/v1/runs/start", body={"run": "run-1", "host": "h1"})[0], 200)

    def recheck(self, who=A1, **kw):
        body = dict({"run": "run-1", "chain": [self.root], "action": "runtime.request"}, **kw)
        return self.req("POST", "/v1/company/recheck", who=who, body=body)

    def test_ok_carries_the_company_head(self):
        head = self.req("GET", "/v1/company", who=A1)[1]["head_seq"]
        self.assertEqual(self.recheck(), (200, {"ok": True, "head_seq": head}))

    def test_refusals(self):
        self.assertEqual(self.req("POST", "/v1/runs/start", who=A2, body={"run": "run-2", "host": "h2"})[0], 200)
        cases = [(dict(run="run-x"), A1, 409, "run_inactive"),
                 (dict(run="run-2"), A1, 409, "run_inactive"),  # A2's live run, rechecked by A1
                 (dict(run="run-2"), A2, 403, "not_delegated"),  # A2's live run, A1's delegation
                 (dict(action="limit.raise"), A1, 403, "not_delegated"),
                 (dict(chain=["co-nope"]), A1, 409, "delegation_retracted")]
        for kw, who, code, error in cases:
            status, out = self.recheck(who=who, **kw)
            self.assertEqual((status, out.get("error")), (code, error), kw)
        status, out = self.req("GET", "/v1/company/recheck", who=A1)
        self.assertEqual((status, out.get("error")), (405, "method_not_allowed"))


if __name__ == "__main__":
    unittest.main()
