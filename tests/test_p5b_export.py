"""Storage P5b: `project export` and `company export` write the server's log as a bundle a host pulls back with
`synthetics project pull P --from FILE` / `synthetics roster company pull --from FILE` (engine PR #257).

With SYNTHETIC_SRC (the engine at the PROJECTS_PIN commit) and the private cluster (RELAY_TEST_PG_BIN): the owner's
`project export TENANT P --out FILE` writes P's log (entries as written, source bytes with the server's redactions
applied, grants with their original by, idempotency keys) to a new 0600 file, prints one summary line and the host's
next command, and writes nothing on the server. A fresh host root that pulls it has the state the pushing host had.
`company export TENANT --out FILE` does the same for the company log. An unknown tenant, a missing project, a bad
project name, a tenant without a company log, an empty log, an existing file and a path inside a git work tree are
refused, and no file is left; no route exports.
"""
import hashlib
import json
import os
import subprocess
import unittest
from pathlib import Path

from tests.helpers import A1, A2
from tests.test_p4b1_company import person
from tests import test_p4d_import as p4d
from tests import test_p5a_project_import as p5a


def fresh_home(tmp, name):
    """A new single-box root with one home in it (no company.json), as a host that pulls."""
    from synthetics.store import Store
    root = Path(tmp) / name
    home = root / "h"
    with Store(home) as s:
        s.initialize("Quill", "manager")
    os.chmod(home, 0o700)
    return root, home


def git_tree(tmp):
    d = Path(tmp) / "repo"
    d.mkdir()
    subprocess.run(["git", "init", "-q", str(d)], check=True, stdin=subprocess.DEVNULL)
    return d


class ProjectExport(p5a.Import):
    def setUp(self):
        p5a.Import.setUp(self)
        self.imp()
        self.out = os.path.join(self.tmp, "out", "server.bundle")
        os.makedirs(os.path.dirname(self.out))

    def server_counts(self, project="p"):
        with self.cluster.connect(self.db) as conn:
            return tuple(conn.execute(
                "SELECT (SELECT count(*) FROM projects.entries WHERE tenant_id = %s AND project = %s), "
                "(SELECT count(*) FROM projects.audit WHERE tenant_id = %s AND project = %s)",
                (self.t, project, self.t, project)).fetchone())

    def exp(self, out=None, project="p", login="owner"):
        return self.cli("project", "export", self.t, project, "--out", out or self.out, login=login)

    def test_export_then_a_fresh_host_pulls_the_same_log(self):
        before = self.server_counts()
        out = self.exp()
        data = Path(self.out).read_bytes()
        back, pushed = self.pp.read_bundle(self.out), self.pp.read_bundle(self.bundle)
        self.assertEqual(out.splitlines()[0], "p\texported 2\thead 2\tgrants 1\tkeys 1\tclosed\tfold %s\tbundle %s"
                         % (back["header"]["fold_sha256"][:12], hashlib.sha256(data).hexdigest()))
        self.assertEqual(out.splitlines()[1], "next, on the host (every home out of company mode): synthetics project "
                                              "pull p --from FILE")
        self.assertEqual(os.stat(self.out).st_mode & 0o777, 0o600)
        self.assertEqual(back["header"]["fold_sha256"], pushed["header"]["fold_sha256"])
        self.assertEqual((back["entries"], back["grants"], back["keys"]),
                         (pushed["entries"], pushed["grants"], pushed["keys"]))
        self.assertTrue(back["header"]["grants_enforced"])
        self.assertEqual(back["header"]["root"], "tenant:%s" % self.t)
        self.assertEqual(self.server_counts(), before)  # a read: no entry, no audit row
        broot, bhome = fresh_home(self.tmp, "broot")
        self.pp.pull(bhome, "p", self.out)
        with self.E["ProjectStore"](broot / "projects" / "p" / "memory.sqlite3", "p") as ps:
            self.assertEqual(ps.state(), self.host_state())

    def test_a_server_redaction_travels_redacted(self):
        src = [e for e in self.pp.read_bundle(self.bundle)["entries"] if e["kind"] == "source"][0]["id"]
        self.cli("project", "redact", self.t, "p", src, "--reason", "test")
        self.exp()
        self.assertNotIn(b"a kept source", Path(self.out).read_bytes())
        self.assertEqual([e for e in self.pp.read_bundle(self.out)["entries"] if e["id"] == src][0]["bytes"], b"")

    def test_refusals_leave_no_file(self):
        repo = git_tree(self.tmp)
        self.cli("project", "add", self.t, "empty")
        cases = [
            (("project", "export", "t_nosuchtenant00", "p", "--out", self.out), "no such tenant"),
            (("project", "export", self.t, "nosuch", "--out", self.out), "no project nosuch"),
            (("project", "export", self.t, "Bad Name", "--out", self.out), "a project name"),
            (("project", "export", self.t, "company", "--out", self.out), "a project name"),
            (("project", "export", self.t, "empty", "--out", self.out), "nothing_to_export"),
            (("project", "export", self.t, "p", "--out", str(repo / "p.bundle")), "bundle_in_git"),
        ]
        for argv, text in cases:
            self.refused(text, *argv)
            self.assertFalse(os.path.exists(self.out), argv)
        self.assertFalse((repo / "p.bundle").exists())
        self.assertEqual(self.heads(), {"p": "head 2", "empty": "head 0"})  # nosuch was not made
        Path(self.out).write_text("keep")
        self.refused("bundle_exists", "project", "export", self.t, "p", "--out", self.out)
        self.assertEqual(Path(self.out).read_text(), "keep")

    def test_no_route_exports(self):
        status, out = self.req("GET", "/v1/project/p/export", who=A1)
        self.assertIn(status, (404, 405), out)


class CompanyExport(p4d.Import):
    def setUp(self):
        p4d.Import.setUp(self)
        self.out = os.path.join(self.tmp, "out", "server-company.bundle")
        os.makedirs(os.path.dirname(self.out))

    def exp(self, out=None, tenant=None):
        return self.cli("company", "export", tenant or self.t, "--out", out or self.out)

    def test_export_then_a_fresh_host_pulls_the_same_log(self):
        self.cli("company", "add", self.t)
        self.imp()
        before = len(self.audit())
        out = self.exp()
        data = Path(self.out).read_bytes()
        back, pushed = self.cp.read_bundle(self.out), self.cp.read_bundle(self.bundle)
        self.assertEqual(out.splitlines()[0], "company\texported 4\thead 4\tgrants 1\tkeys 1\tfold %s\tbundle %s"
                         % (back["header"]["fold_sha256"][:12], hashlib.sha256(data).hexdigest()))
        self.assertEqual(out.splitlines()[1], "next, on the host (every home out of company mode): synthetics roster "
                                              "company pull --from FILE")
        self.assertEqual(os.stat(self.out).st_mode & 0o777, 0o600)
        self.assertEqual(back["header"]["fold_sha256"], pushed["header"]["fold_sha256"])
        self.assertEqual((back["entries"], back["grants"]), (pushed["entries"], pushed["grants"]))
        self.assertEqual(len(self.audit()), before)  # a read: no audit row
        broot, bhome = fresh_home(self.tmp, "broot")
        self.cp.pull(bhome, self.out)
        with self.roster.CompanyStore(self.roster.company_path(broot)) as cs:
            self.assertEqual(cs.state(), self.host_fold())

    def test_refusals_leave_no_file(self):
        self.refused("no company log", "company", "export", self.t, "--out", self.out)
        self.refused("no such tenant", "company", "export", "t_nosuchtenant00", "--out", self.out)
        self.cli("company", "add", self.t)
        self.refused("nothing_to_export", "company", "export", self.t, "--out", self.out)
        self.assertFalse(os.path.exists(self.out))
        self.cli("company", "append", self.t, self.file("p.json", [person("emp-srv")]), "--by", "david")
        Path(self.out).write_text("keep")
        self.refused("bundle_exists", "company", "export", self.t, "--out", self.out)
        self.assertEqual(Path(self.out).read_text(), "keep")

    def test_no_route_exports(self):
        self.cli("company", "add", self.t)
        status, out = self.req("GET", "/v1/company/export", who=A2)
        self.assertIn(status, (404, 405), out)


if __name__ == "__main__":
    unittest.main()
