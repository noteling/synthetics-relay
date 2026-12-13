"""Compare existing laptop histories before anyone imports one."""
from pathlib import Path

from tests.helpers import A1
from tests.test_p5a_project_import import Import


class Preflight(Import):
    def check(self, *files):
        return self.cli("project", "preflight", self.t, "p", *files)

    def test_missing_then_equal_without_writes(self):
        out = self.check(self.bundle)
        self.assertIn("server missing", out)
        self.assertIn("file1 head 2", out)
        self.assertEqual(self.heads(), {})
        self.imp()
        before = self.audit()
        out = self.check(self.bundle)
        self.assertIn("server vs file1: equal", out)
        self.assertNotIn("kept", out)
        self.assertEqual(self.audit(), before)

    def extend(self, name):
        with self.host() as ps:
            ps.append([{"kind": "post", "body": {"topic": name, "body": "private"}}], author=A1)
        return self.export(name)

    def test_prefix_in_both_directions(self):
        longer = self.extend("long")
        self.imp(longer)
        out = self.check(self.bundle, longer)
        self.assertIn("server vs file1: right is prefix (2 shared)", out)
        self.assertIn("file1 vs file2: left is prefix (2 shared)", out)
        self.assertIn("server vs file2: equal", out)

    def test_two_forks_even_when_server_is_their_common_prefix(self):
        import shutil
        self.imp()
        before = self.audit()
        backup = Path(self.tmp) / "copy"
        shutil.copytree(self.root, backup)
        left = self.extend("alice")
        self.root = backup
        right = self.extend("bob")
        with self.assertRaisesRegex(SystemExit, "divergent"):
            self.check(left, right)
        self.assertEqual(before, self.audit())
        self.assertEqual(self.heads()["p"], "head 2")

    def test_conflicting_grant(self):
        self.imp()
        self.cli("project", "grant", self.t, "p", A1, "read")
        with self.assertRaisesRegex(SystemExit, "grant conflicts 1"):
            self.check(self.bundle)

    def test_owner_and_inputs(self):
        args = ("project", "preflight", self.t, "p", self.bundle)
        self.refused("owner", *args, login="app")
        self.refused("no such tenant", "project", "preflight", "unknown", "p", self.bundle)
        self.refused("project mismatch", "project", "preflight", self.t, "q", self.bundle)
        self.refused("not readable", *args, self.bundle + ".missing")
        Path(self.bundle).write_bytes(b"private")
        self.refused("invalid bundle", *args)
        self.assertEqual(self.heads(), {})

    def altered(self, kind, **changes):
        import hashlib
        import json
        path = Path(self.tmp) / "changed.bundle"
        first, *lines = Path(self.bundle).read_bytes().splitlines()
        header = json.loads(first)
        items = [json.loads(line) for line in lines]
        next(item for item in items if item.get("kind", item["t"]) == kind).update(changes)
        body = b"".join(json.dumps(item).encode() + b"\n" for item in items)
        header["body_sha256"] = hashlib.sha256(body).hexdigest()
        path.write_bytes(json.dumps(header).encode() + b"\n" + body)
        self.pp.read_bundle(path)
        return str(path)

    def test_only_source_bytes_differ(self):
        self.imp()
        with self.assertRaisesRegex(SystemExit, "divergent at seq 2"):
            self.check(self.altered("source", bytes_b64="YQ=="))

    def test_only_key_payload_differs(self):
        self.imp()
        with self.assertRaisesRegex(SystemExit, "key conflicts 1") as cm:
            self.check(self.altered("key", payload="private"))
        self.assertNotIn("private", str(cm.exception))
        self.assertNotIn("k-1", str(cm.exception))

    def test_extra_grant_not_silently_equal(self):
        from tests.helpers import A2
        self.imp()
        self.cli("project", "grant", self.t, "p", A2, "read")
        self.assertIn("grant conflicts 0, left-only 1, right-only 0", self.check(self.bundle))

    def reuse(self, *files):
        return self.cli("project", "preflight", "--reuse", self.t, "p", *files)

    def test_reuse_two_roots_one_import(self):
        import shutil
        from tests.helpers import A2
        self.imp()
        self.cli("project", "grant", self.t, "p", A2, "read")
        before = self.audit()
        other = Path(self.tmp) / "other"
        shutil.copytree(self.root, other)
        second = str(other.parent / "second.bundle")
        self.pp.export_bundle(other, "p", second, host="host-b")
        out = self.reuse(self.bundle, second)
        self.assertIn("left-only 1", out)
        self.assertIn("skip import", out)
        self.assertEqual(before, self.audit())
        self.assertEqual(self.req("GET", "/v1/project/p/state", who=A2), (200, self.host_state()))

    def test_reuse_missing(self):
        with self.assertRaisesRegex(SystemExit, "server missing"):
            self.reuse(self.bundle)
        self.assertEqual(self.heads(), {})

    def test_reuse_refuses_either_prefix_even_after_equal(self):
        longer = self.extend("long")
        self.imp()
        with self.assertRaisesRegex(SystemExit, "log length"):
            self.reuse(self.bundle, longer)
        self.imp(longer, "--resume")
        with self.assertRaisesRegex(SystemExit, "log length"):
            self.reuse(self.bundle)

    def test_reuse_missing_grant(self):
        from tests.helpers import A2
        self.imp()
        with self.host() as ps:
            ps.grant(A2, "read", by="operator:david")
        with self.assertRaisesRegex(SystemExit, "missing grant"):
            self.reuse(self.export("more"))

    def test_reuse_missing_key(self):
        self.imp()
        with self.assertRaisesRegex(SystemExit, "missing key"):
            self.reuse(self.altered("key", key="other-key"))

    def test_reuse_conflict_still_refused(self):
        self.imp()
        with self.assertRaisesRegex(SystemExit, "divergent"):
            self.reuse(self.altered("source", bytes_b64="YQ=="))

    def test_reuse_requires_server_grants_enforced(self):
        from unittest.mock import patch
        self.imp()
        service = self.E["service"]
        read = service._server_rows

        def open_snapshot(backend):
            return dict(read(backend), grants_on=False)

        with patch.object(service, "_server_rows", open_snapshot):
            with self.assertRaisesRegex(SystemExit, "not enforced"):
                self.reuse(self.bundle)

    def test_confirm_both_then_rollback_before_writes(self):
        import json
        import shutil
        from urllib.parse import urlsplit
        from tests.helpers import A2
        from tests.test_p3b_projects import jcall

        def transport(method, url, headers, data, timeout):
            parts = urlsplit(url)
            status, body, _ = jcall(self.app, method, parts.path, headers["Authorization"].split()[1],
                                    query=parts.query, raw=data)
            return status, json.dumps(body).encode()

        initial = self.host_state()
        other = Path(self.tmp) / "second"
        shutil.copytree(self.root, other)
        second = str(other.parent / "b.bundle")
        self.pp.export_bundle(other, "p", second, host="b")
        self.imp()
        self.cli("project", "grant", self.t, "p", A2, "read")
        self.reuse(self.bundle, second)
        saved = []
        for root, who, bundle in [(self.root, A1, self.bundle), (other, A2, second)]:
            home = root / who
            home.mkdir()
            cfg = dict(server="https://relay.invalid", tenant=self.t, token_file="token")
            for name, value in [("company.json", json.dumps(cfg)), ("token", self.ta[who])]:
                (home / name).write_text(value)
                (home / name).chmod(0o600)
            result = self.pp.confirm(home, "p", bundle, transport=transport)
            self.assertEqual(result["head"], 2)
            local = root / "projects/p/memory.sqlite3"
            self.assertFalse(local.exists())
            remote = self.E["remote"]
            client = remote.RemoteProject(remote.load_config(home), "p", me=who, transport=transport)
            self.assertEqual(client.state(), initial)
            saved.append((home, Path(result["renamed_to"]), local))
        self.assertEqual(sum(a == "import" for a, _ in self.audit()), 1)
        for home, backup, local in saved:
            (home / "company.json").unlink()
            backup.rename(local)
            self.root = home.parent
            self.assertEqual(self.host_state(), initial)
