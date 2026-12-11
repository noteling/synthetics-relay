"""Storage P4d: `company import` loads a host's `synthetics roster company push` bundle (engine PR #252).

With SYNTHETIC_SRC (the engine at the PROJECTS_PIN commit) and the private cluster (RELAY_TEST_PG_BIN): the owner's
`company import TENANT FILE --by LABEL` puts the host's company log (entries as written, grants with their original
by, idempotency keys) into the tenant's empty company log in one transaction with one `import` audit row naming the
bundle's sha256; every token then reads the same fold the host had. A log with entries is refused unless --resume
over an equal prefix; a bundle whose body and header disagree, an empty --by, an unknown tenant and a tenant without
a company log are refused before anything is written; the app login is refused by the database; no route imports.
"""
import hashlib
import json
import os
import unittest
from pathlib import Path

from tests.helpers import A1, A2
from tests.test_p4b1_company import Company, exported_root, person


class Import(Company):
    def setUp(self):
        Company.setUp(self)
        from synthetics import companypush, roster  # an engine before P4d has none: these tests fail there
        self.cp, self.roster = companypush, roster
        self.root = Path(self.tmp) / "host"
        self.local = roster.company_path(self.root)
        with roster.CompanyStore(self.local) as cs:
            cs.append([person(A1), person(A2), person("david", "David", "human")], author="operator:david",
                      operator=True)
            cs.append([{"kind": "delegation", "body": exported_root(A1)}], author="operator:david", operator=True,
                      key="root-1")
            cs.grant(A1, "write", by="operator:david")
        self.bundle = self.export("company.bundle")

    def export(self, name):
        path = os.path.join(self.tmp, name)
        self.cp.export_bundle(self.root, path)
        return path

    def host_fold(self):
        with self.roster.CompanyStore(self.local) as cs:
            return cs.state()

    def audit(self):
        with self.cluster.connect(self.db) as conn:
            rows = conn.execute("SELECT action, detail FROM projects.audit WHERE tenant_id = %s AND project = "
                                "'company' ORDER BY seq", (self.t,)).fetchall()
        return [(a, json.loads(d)) for a, d in rows]

    def imp(self, path=None, *extra, login="owner"):
        return self.cli("company", "import", self.t, path or self.bundle, "--by", "david", *extra, login=login)

    def refused(self, text, *argv, login="owner"):
        with self.assertRaises(SystemExit) as cm:
            self.cli(*argv, login=login)
        self.assertIn(text, str(cm.exception), argv)


class OwnerImport(Import):
    def test_import_then_every_token_reads_the_hosts_fold(self):
        self.cli("company", "add", self.t)
        sha = hashlib.sha256(Path(self.bundle).read_bytes()).hexdigest()
        # an importer label unlike the host grant's by (operator:david), so a grant that took the importer's by shows
        out = self.cli("company", "import", self.t, self.bundle, "--by", "ops", login="owner")
        self.assertEqual(out.splitlines()[0], "company\timported 4\thead 4\tresumed from 0\tgrants 1\tkeys 1\tfold %s"
                         "\tbundle %s" % (self.cp.read_bundle(self.bundle)["header"]["fold_sha256"][:12], sha))
        self.assertIn("roster company push --confirm", out)
        status, st = self.req("GET", "/v1/company/state", who=A2)
        self.assertEqual(status, 200, st)
        self.assertEqual(st, self.host_fold())
        self.assertIn("company\thead 4\tpeople 3\tdelegations 1\t%s=write\n" % A1, self.cli("company", "show", self.t))
        rows = [r for r in self.audit() if r[0] == "import"]
        self.assertEqual(len(rows), 1)
        self.assertEqual((rows[0][1]["bundle_sha256"], rows[0][1]["by"]), (sha, "operator:ops"))
        self.assertEqual(rows[0][1]["grants"][0]["by"], "operator:david")
        with self.cluster.connect(self.db) as conn:
            (by,) = conn.execute("SELECT granted_by FROM projects.grants WHERE tenant_id = %s AND project = 'company' "
                                 "AND employee = %s", (self.t, A1)).fetchone()
        self.assertEqual(by, "operator:david")  # the original by, not the importer

    def test_a_log_with_entries_is_refused_and_resume_continues(self):
        self.cli("company", "add", self.t)
        self.imp()
        self.refused("not_empty", "company", "import", self.t, self.bundle, "--by", "david")
        with self.roster.CompanyStore(self.local) as cs:
            cs.append([person("emp-late")], author="operator:david", operator=True)
        later = self.export("later.bundle")
        out = self.imp(later, "--resume")
        self.assertTrue(out.startswith("company\timported 1\thead 5\tresumed from 4\tgrants 0\tkeys 0\t"), out)
        self.assertEqual(self.req("GET", "/v1/company/state", who=A1)[1], self.host_fold())
        self.assertEqual([a for a, _ in self.audit() if a == "import"], ["import", "import"])

    def test_resume_refuses_a_different_log(self):
        self.cli("company", "add", self.t)
        self.cli("company", "append", self.t, self.file("p.json", [person("emp-srv")]), "--by", "david")
        self.refused("resume_mismatch", "company", "import", self.t, self.bundle, "--by", "david", "--resume")
        self.assertIn("company\thead 1\t", self.cli("company", "show", self.t))

    def test_refusals_write_nothing(self):
        self.refused("no company log", "company", "import", self.t, self.bundle, "--by", "david")
        self.cli("company", "add", self.t)
        lines = Path(self.bundle).read_bytes().split(b"\n")
        bad = os.path.join(self.tmp, "bad.bundle")
        Path(bad).write_bytes(b"\n".join([lines[0], lines[1].replace(b"david", b"davie")] + lines[2:]))
        # a changed grant line: counts, seqs and the entries' fold still agree, so only the body sha refuses it
        grant = [i for i, x in enumerate(lines) if x.startswith(b'{"at":') and b'"t":"grant"' in x]
        self.assertEqual(len(grant), 1, lines)
        forged = list(lines)
        forged[grant[0]] = forged[grant[0]].replace(b'"mode":"write"', b'"mode":"read"')
        self.assertNotEqual(forged, lines)
        bad_grant = os.path.join(self.tmp, "bad-grant.bundle")
        Path(bad_grant).write_bytes(b"\n".join(forged))
        cases = [
            (("company", "import", self.t, bad, "--by", "david"), "bad_bundle"),
            (("company", "import", self.t, bad_grant, "--by", "david"), "body_sha256"),
            (("company", "import", self.t, self.bundle, "--by", " "), "--by"),
            (("company", "import", self.t, self.bundle, "--by", "da\x07vid"), "--by"),  # the relay's own label check
            (("company", "import", "t_nosuchtenant00", self.bundle, "--by", "david"), "no such tenant"),
            (("company", "import", self.t, os.path.join(self.tmp, "missing"), "--by", "david"), "not readable"),
        ]
        for argv, text in cases:
            self.refused(text, *argv)
        self.refused("refused by the database", "company", "import", self.t, self.bundle, "--by", "david",
                     login="app")
        self.assertIn("company\thead 0\t", self.cli("company", "show", self.t))
        self.assertEqual([a for a, _ in self.audit() if a == "import"], [])

    def test_no_route_imports(self):
        self.cli("company", "add", self.t)
        status, out = self.req("POST", "/v1/company/import", body={"bundle": "x"})
        self.assertIn(status, (404, 405), out)
        self.assertIn("company\thead 0\t", self.cli("company", "show", self.t))


if __name__ == "__main__":
    unittest.main()
