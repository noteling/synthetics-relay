"""Storage P4b1: the company log on the relay (/v1/company..., the owner's `company` commands).

With SYNTHETIC_SRC (the engine at the PROJECTS_PIN commit) and the private cluster (RELAY_TEST_PG_BIN): the owner
makes the tenant's company log and writes people with `company append`; a root exported by `synthetics authority
delegate ... --export` goes in with `company append-root` and keeps its verified_on, and a root without one, or with a
parent, is refused; every token of the tenant reads the log through the relay, a token writes it only as a session
(a run it registered, the company write grant), never as the owner; the list route's heads carry it; another tenant
sees none of it.
"""
import io
import json
import os
import shutil
import tempfile
import unittest

from tests.helpers import A1, A2, A3, RelayCase
from tests import test_p3b_projects as p3b
from tests.test_p3b_projects import engine, jcall

AUTH = {"channel": "fieldpost", "at": "2026-12-10T00:00:00Z"}


def person(pid, name=None, kind="employee"):
    return {"kind": "person", "body": {"id": pid, "name": name or pid, "kind": kind, "source": "test",
                                       "certainty": "stated"}}


def exported_root(grantee, verified_on="host-a:/Users/o/home"):
    body = {"grantee": grantee, "actions": ["runtime.request"],
            "scope": {"runtime.request": {"homes": ["employees"]}},
            "sources": [{"event": "event-1", "excerpt": "you may restart workers", "auth": AUTH}]}
    if verified_on is not None:
        body["verified_on"] = verified_on
    return body


class Company(RelayCase):
    backend = "postgres"
    _postgres = p3b.OnPostgres._postgres
    cli = p3b.OnPostgres.cli

    def setUp(self):
        self.E = engine()
        if self.E is None or not hasattr(self.E["service"], "open_company"):
            self.skipTest("set SYNTHETIC_SRC to a noteling/synthetic checkout at the PROJECTS_PIN commit (P4b1)")
        RelayCase.setUp(self)
        self.ta = self.tenant("acme", routes=())
        self.tb = self.tenant("bravo", routes=())
        self.t = self.ta["tenant"]
        self.tmp = tempfile.mkdtemp(prefix="p4b1-")
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def req(self, method, path, who=A1, body=None, query="", toks=None):
        return jcall(self.app, method, path, (toks or self.ta)[who], body=body, query=query)[:2]

    def file(self, name, data):
        path = os.path.join(self.tmp, name)
        with open(path, "w") as fh:
            json.dump(data, fh)
        return path

    def seeded(self):
        self.cli("company", "add", self.t)
        self.cli("company", "append", self.t, self.file("people.json", [person(A1), person(A2), person(A3),
                                                                        person("david", "David", "human")]),
                 "--by", "david")
        self.cli("company", "grant", self.t, A1, "write")


class OwnerCli(Company):
    def test_add_append_grant_show(self):
        self.assertEqual(self.cli("company", "add", self.t),
                         "%s\tcompany\tready (every token of the tenant reads it; company grant to write)\n" % self.t)
        out = self.cli("company", "append", self.t, self.file("p.json", [person(A1)]), "--by", "david")
        self.assertTrue(out.startswith("company\tseq 1-1\tco-"), out)
        self.assertEqual(self.cli("company", "grant", self.t, A1, "write"), "company\t%s\twrite\n" % A1)
        self.assertEqual(self.cli("company", "show", self.t),
                         "company\thead 1\tpeople 1\tdelegations 0\t%s=write\n" % A1)
        self.assertEqual(self.cli("company", "revoke", self.t, A1), "company\t%s\trevoked\n" % A1)

    def test_append_root_keeps_verified_on(self):
        self.seeded()
        self.cli("company", "append-root", self.t, self.file("root.json", exported_root(A1)), "--by", "david")
        status, st = self.req("GET", "/v1/company/state", who=A2)
        self.assertEqual(status, 200)
        (d,) = st["delegations"].values()
        self.assertEqual((d["grantee"], d["verified_on"], d["by"]), (A1, "host-a:/Users/o/home", "operator:david"))

    def test_refusals(self):
        cases = [
            (("company", "show", self.t), "no company log"),
            (("company", "add", "t_nosuchtenant00"), "no such tenant"),
        ]
        for argv, text in cases:
            with self.assertRaises(SystemExit) as cm:
                self.cli(*argv)
            self.assertIn(text, str(cm.exception), argv)
        self.seeded()
        root = exported_root(A1)
        cases = [
            (("company", "append-root", self.t, self.file("r1.json", exported_root(A1, verified_on=None)), "--by",
              "david"), "unverified_root: an exported root carries verified_on"),  # the CLI's own check, first
            (("company", "append-root", self.t, self.file("r1b.json", dict(root, sources=[
                {"event": "event-1", "excerpt": "you may restart workers"}])), "--by", "david"),
             "not_human_source: an exported root cites verified sources"),
            (("company", "append-root", self.t, self.file("r1c.json", dict(root, extra="x")), "--by", "david"),
             "bad_entry: an exported root has no parent and no keys"),
            (("company", "append-root", self.t, self.file("r2.json", dict(root, parent="co-x")), "--by", "david"),
             "bad_entry"),
            (("company", "append", self.t, self.file("r3.json", [{"kind": "delegation", "body": root}]), "--by",
              "david"), "append-root"),
            (("company", "append", self.t, self.file("r4.json", {"kind": "person"}), "--by", "david"), "JSON list"),
            (("company", "append", self.t, self.file("r5.json", [person(A1)]), "--by", " "), "--by"),
            (("company", "append-root", self.t, os.path.join(self.tmp, "missing.json"), "--by", "david"),
             "not a readable JSON file"),
        ]
        for argv, text in cases:
            with self.assertRaises(SystemExit) as cm:
                self.cli(*argv)
            self.assertIn(text, str(cm.exception), argv)
        with self.assertRaises(SystemExit) as cm:  # relay_app cannot grant (the grants table is the owner's)
            self.cli("company", "grant", self.t, A2, "write", login="app")
        self.assertTrue(str(cm.exception).startswith("company grant: "))
        self.assertIn("people 4\t", self.cli("company", "show", self.t))

    def test_the_server_refuses_an_unverified_root_without_the_cli(self):
        # H1 holds on the server itself: an owner write that skips `company append-root` still needs verified_on.
        self.seeded()
        svc = self.E["service"]
        cs = svc.open_company(self.owner_dsn, self.t)
        try:
            with self.assertRaises(svc.ProjectError) as cm:
                cs.append([{"kind": "delegation", "body": exported_root(A1, verified_on=None)}],
                          author="operator:david", operator=True)
            self.assertIn("a root on the company server carries verified_on", str(cm.exception))
            self.assertEqual(cs.state()["delegations"], {})
        finally:
            cs.close()


class Routes(Company):
    def setUp(self):
        Company.setUp(self)
        self.seeded()

    def test_every_token_of_the_tenant_reads(self):
        for who in (A1, A2, A3):
            status, st = self.req("GET", "/v1/company/state", who=who)
            self.assertEqual(status, 200)
            self.assertEqual(sorted(st["people"]), sorted([A1, A2, A3, "david"]))
            status, page = self.req("GET", "/v1/company/entries", who=who, query="after=0")
            self.assertEqual((status, page["head_seq"], len(page["entries"])), (200, 4, 4))

    def test_another_tenant_sees_none_of_it(self):
        status, out = self.req("GET", "/v1/company/state", toks=self.tb)
        self.assertEqual((status, out["error"]), (404, "unknown_project"))

    def test_heads_carry_the_company_log(self):
        status, out = self.req("GET", "/v1/project", who=A3)
        self.assertEqual(status, 200)
        self.assertEqual(out["projects"], [])
        self.assertEqual(out["heads"]["company"]["head_seq"], 4)

    def test_a_session_writes_and_the_owner_flag_is_refused(self):
        self.assertEqual(self.req("POST", "/v1/runs/start", body={"run": "run-1", "host": "h1"})[0], 200)
        body = {"batch": [person("emp-new", "New")], "run": "run-1", "fenced": True}
        status, out = self.req("POST", "/v1/company/append", body=body)
        self.assertEqual(status, 200, out)
        status, st = self.req("GET", "/v1/company/state", who=A2)
        self.assertEqual(st["people"]["emp-new"]["history"][0]["by"], A1)
        for extra, code, error in ((dict(operator=True), 403, "operator_only"), (dict(run=None), 400, "run_required"),
                                   (dict(run="run-x"), 409, "run_inactive"),
                                   (dict(author=A2), 403, "author_mismatch")):
            status, out = self.req("POST", "/v1/company/append", body=dict(body, **extra))
            self.assertEqual((status, out.get("error")), (code, error), extra)
        self.assertEqual(self.req("POST", "/v1/runs/start", who=A2, body={"run": "run-2", "host": "h2"})[0], 200)
        status, out = self.req("POST", "/v1/company/append", who=A2,
                               body={"batch": [person("emp-b")], "run": "run-2", "fenced": True})
        self.assertEqual((status, out["error"]), (403, "no_grant"))

    def test_no_token_no_read(self):
        status, out, _h = jcall(self.app, "GET", "/v1/company/state")
        self.assertEqual(status, 401)


if __name__ == "__main__":
    unittest.main()
