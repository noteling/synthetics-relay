"""Storage P5a: `project import` loads a host's `synthetics project push P --out` bundle (engine PR #256), and
`project add` / `project import` make a project closed through the engine's public make_closed.

With SYNTHETIC_SRC (the engine at the PROJECTS_PIN commit) and the private cluster (RELAY_TEST_PG_BIN): the owner's
`project import TENANT P FILE --by LABEL` makes P if it is missing, closed (grants enforced, even when the host's
project was still open), then loads the host's log (entries as written, source bytes, grants with their original by,
idempotency keys) in one transaction with one `import` audit row naming the bundle's sha256; a granted token then
reads the state the host had and any other token is refused. The bundle is read and checked before P is made. A
log with entries is refused unless --resume over an
equal prefix; another project's bundle, a bundle whose body and header disagree, an empty --by, a bad project name, an
unknown tenant and a missing file are refused before anything is imported; the app login is refused by the database;
no route imports. `project add` keeps its output and its one `grants_on` row.
"""
import hashlib
import json
import os
import unittest
from pathlib import Path

from tests.helpers import A1, A2
from tests.test_p4b1_company import Company


class Import(Company):
    def setUp(self):
        Company.setUp(self)
        try:  # an engine before P5a has neither: these tests fail there
            from synthetics import projectpush
        except ImportError:
            projectpush = None
        self.assertIsNotNone(projectpush, "the engine at PROJECTS_PIN has no projectpush (storage P5a)")
        self.assertTrue(hasattr(self.E["service"], "make_closed"), "the engine has no make_closed (storage P5a)")
        self.pp = projectpush
        self.root = Path(self.tmp) / "host"
        with self.host() as ps:
            ps.grant(A1, "write", by="operator:david")
            ps.append([{"kind": "post", "body": {"topic": "hello", "body": "kept text"}}], author=A1, key="k-1")
            ps.append([{"kind": "source", "body": {"origin": {"role": "human"}}, "bytes": "a kept source"}],
                      author="operator:op", operator=True)
        self.bundle = self.export("p.bundle")

    def host(self, name="p"):
        return self.E["ProjectStore"](self.root / "projects" / name / "memory.sqlite3", name)

    def export(self, out, name="p"):
        path = os.path.join(self.tmp, out)
        self.pp.export_bundle(self.root, name, path, host="host-a")
        return path

    def host_state(self, name="p"):
        with self.host(name) as ps:
            return ps.state()

    def audit(self, project="p"):
        with self.cluster.connect(self.db) as conn:
            rows = conn.execute("SELECT action, detail FROM projects.audit WHERE tenant_id = %s AND project = %s "
                                "ORDER BY seq", (self.t, project)).fetchall()
        return [(a, json.loads(d)) for a, d in rows]

    def imp(self, path=None, *extra, project="p", login="owner"):
        return self.cli("project", "import", self.t, project, path or self.bundle, "--by", "david", *extra,
                        login=login)

    def refused(self, text, *argv, login="owner"):
        with self.assertRaises(SystemExit) as cm:
            self.cli(*argv, login=login)
        self.assertIn(text, str(cm.exception), argv)

    def heads(self):
        listing = self.cli("project", "list", self.t)
        return {line.split("\t")[0]: line.split("\t")[1] for line in listing.splitlines()}


class OwnerImport(Import):
    def test_import_then_the_granted_token_reads_the_hosts_state(self):
        sha = hashlib.sha256(Path(self.bundle).read_bytes()).hexdigest()
        fold = self.pp.read_bundle(self.bundle)["header"]["fold_sha256"]
        # an importer label unlike the host grant's by (operator:david), so a grant that took the importer's by shows
        out = self.cli("project", "import", self.t, "p", self.bundle, "--by", "ops")
        self.assertEqual(out.splitlines()[0], "p\timported 2\thead 2\tresumed from 0\tgrants 1\tkeys 1\tclosed\t"
                         "fold %s\tbundle %s" % (fold[:12], sha))
        self.assertIn("synthetics project push p --confirm FILE", out)
        status, st = self.req("GET", "/v1/project/p/state", who=A1)
        self.assertEqual(status, 200, st)
        self.assertEqual(st, self.host_state())
        self.assertEqual(self.req("GET", "/v1/project/p/state", who=A2)[0], 403)  # closed: no grant, no read
        rows = self.audit()
        self.assertEqual([a for a, _ in rows].count("import"), 1)
        self.assertEqual([d["by"] for a, d in rows if a == "grants_on"], ["operator:ops"])  # one, by the importer
        imp = [d for a, d in rows if a == "import"][0]
        self.assertEqual((imp["bundle_sha256"], imp["by"], imp["host"]), (sha, "operator:ops", "host-a"))
        with self.cluster.connect(self.db) as conn:
            (by,) = conn.execute("SELECT granted_by FROM projects.grants WHERE tenant_id = %s AND project = 'p' "
                                 "AND employee = %s", (self.t, A1)).fetchone()
        self.assertEqual(by, "operator:david")  # the original by, not the importer

    def test_an_open_host_project_arrives_closed(self):
        with self.host("q") as ps:
            ps.append([{"kind": "post", "body": {"topic": "open", "body": "no grant yet"}}], author=A2)
        bundle = self.export("q.bundle", "q")
        self.assertFalse(self.pp.read_bundle(bundle)["header"].get("grants_enforced"))
        out = self.imp(bundle, project="q")
        self.assertTrue(out.startswith("q\timported 1\thead 1\tresumed from 0\tgrants 0\tkeys 0\tclosed\t"), out)
        for who in (A1, A2):
            self.assertEqual(self.req("GET", "/v1/project/q/state", who=who)[0], 403, who)
        self.cli("project", "grant", self.t, "q", A2, "read")
        self.assertEqual(self.req("GET", "/v1/project/q/state", who=A2), (200, self.host_state("q")))
        self.assertEqual([d["by"] for a, d in self.audit("q") if a == "grants_on"], ["operator:david"])

    def test_into_a_project_made_by_project_add(self):
        self.assertEqual(self.cli("project", "add", self.t, "p"), "%s\tp\tclosed until project grant\n" % self.t)
        out = self.imp()
        self.assertTrue(out.startswith("p\timported 2\thead 2\t"), out)
        self.assertEqual(self.req("GET", "/v1/project/p/state", who=A1), (200, self.host_state()))
        self.assertEqual([d["by"] for a, d in self.audit() if a == "grants_on"], ["relay-owner"])  # add closed it

    def test_a_log_with_entries_is_refused_and_resume_continues(self):
        self.imp()
        self.refused("not_empty", "project", "import", self.t, "p", self.bundle, "--by", "david")
        with self.host() as ps:
            ps.append([{"kind": "post", "body": {"topic": "late", "body": "after the push"}}], author=A1)
        later = self.export("later.bundle")
        out = self.imp(later, "--resume")
        self.assertTrue(out.startswith("p\timported 1\thead 3\tresumed from 2\tgrants 0\tkeys 0\tclosed\t"), out)
        self.assertEqual(self.req("GET", "/v1/project/p/state", who=A1)[1], self.host_state())
        self.assertEqual([a for a, _ in self.audit() if a == "import"], ["import", "import"])

    def test_resume_refuses_a_different_log(self):
        self.cli("project", "add", self.t, "p")
        self.cli("project", "grant", self.t, "p", A2, "write")
        status, out = self.req("POST", "/v1/project/p/append", who=A2,
                               body={"batch": [{"kind": "post", "body": {"topic": "srv", "body": "here first"}}]})
        self.assertEqual(status, 200, out)
        self.refused("resume_mismatch", "project", "import", self.t, "p", self.bundle, "--by", "david", "--resume")
        self.assertEqual(self.heads()["p"], "head 1")

    def test_refusals_import_nothing(self):
        lines = Path(self.bundle).read_bytes().split(b"\n")
        bad = os.path.join(self.tmp, "bad.bundle")
        Path(bad).write_bytes(b"\n".join([lines[0], lines[1].replace(b"kept text", b"kept test")] + lines[2:]))
        self.assertNotEqual(Path(bad).read_bytes(), Path(self.bundle).read_bytes())
        cases = [
            (("project", "import", self.t, "p", bad, "--by", "david"), "bad_bundle"),
            (("project", "import", self.t, "other", self.bundle, "--by", "david"), "bad_bundle"),  # p's bundle
            (("project", "import", self.t, "p", self.bundle, "--by", " "), "--by"),
            (("project", "import", self.t, "p", self.bundle, "--by", "da\x07vid"), "--by"),
            (("project", "import", self.t, "Bad Name", self.bundle, "--by", "david"), "a project name"),
            (("project", "import", self.t, "company", self.bundle, "--by", "david"), "a project name"),
            (("project", "import", "t_nosuchtenant00", "p", self.bundle, "--by", "david"), "no such tenant"),
            (("project", "import", self.t, "p", os.path.join(self.tmp, "missing"), "--by", "david"), "not readable"),
        ]
        for argv, text in cases:
            self.refused(text, *argv)
        self.assertEqual(self.heads(), {})  # not even an empty project: the bundle is read before P is made
        self.cli("project", "add", self.t, "p")
        self.refused("refused by the database", "project", "import", self.t, "p", self.bundle, "--by", "david",
                     login="app")
        self.assertEqual(self.heads()["p"], "head 0")
        self.assertEqual([a for a, _ in self.audit() if a == "import"], [])

    def test_no_route_imports(self):
        self.cli("project", "add", self.t, "p")
        self.cli("project", "grant", self.t, "p", A1, "write")
        status, out = self.req("POST", "/v1/project/p/import", body={"bundle": "x"})
        self.assertIn(status, (404, 405), out)
        self.assertEqual(self.heads()["p"], "head 0")


class AddCloses(Import):
    def test_project_add_closes_once_through_the_engine(self):
        t = self.t
        self.assertEqual(self.cli("project", "add", t, "r"), "%s\tr\tclosed until project grant\n" % t)
        self.assertEqual(self.cli("project", "add", t, "r"), "%s\tr\tclosed until project grant\n" % t)
        self.assertEqual([(a, d) for a, d in self.audit("r") if a == "grants_on"],
                         [("grants_on", {"by": "relay-owner"})])
        self.assertEqual(self.req("GET", "/v1/project/r/state", who=A1)[0], 403)

    def test_the_relay_no_longer_reaches_into_the_engines_private_names(self):
        src = (Path(__file__).resolve().parent.parent / "relay" / "cli.py").read_text(encoding="utf-8")
        self.assertNotIn("_warranted", src)


if __name__ == "__main__":
    unittest.main()
