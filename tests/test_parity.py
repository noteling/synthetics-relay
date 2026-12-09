"""Q2 parity with synthetics-telemetry's tenancy (vendored, not shared). relay/tenancy.py is a copy of telemetry's
Control tenant/token code and auth bearer path at the commit in relay/TELEMETRY_PIN, with the differences listed
there. The behavioural half always runs. The source half runs when TELEMETRY_SRC points at a telemetry checkout:
it checks the checkout is at the pinned commit's file hashes and that each vendored function matches its original
after the documented substitutions."""
import hashlib
import inspect
import os
import re
import unittest

from relay import tenancy
from relay.storage.sqlite import SqliteStorage

from tests.helpers import A1, RelayCase

PIN = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "relay", "TELEMETRY_PIN")


def read_pin():
    pin = {"files": {}, "same": [], "subst": [], "absent": [], "changed": [], "added": []}
    with open(PIN, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            key, _, value = line.partition(" ")
            if key == "commit":
                pin["commit"] = value
            elif key == "file":
                path, sha = value.split()
                pin["files"][path] = sha
            elif key == "same":
                pin["same"].append(value)
            elif key == "changed":
                pin["changed"].append(value)
            elif key == "absent":
                pin["absent"].append(value)
            elif key == "added":
                pin["added"].append(value)
            elif key == "subst":
                old, new = value.split(" => ")
                pin["subst"].append((old, new))
    return pin


class PinTest(unittest.TestCase):
    def test_pin_names_commit_files_and_functions(self):
        pin = read_pin()
        self.assertRegex(pin["commit"], r"^[0-9a-f]{40}$")
        self.assertEqual(sorted(pin["files"]), ["telemetry/auth.py", "telemetry/contract.py", "telemetry/store.py"])
        self.assertIn("Control.disable_tenant", pin["same"])
        self.assertIn("Control.revoke_token", pin["same"])
        self.assertIn("format_ts", pin["same"])
        self.assertIn("parse_ts", pin["same"])

    def test_tenancy_helpers_are_all_pinned(self):
        """Every function and method in relay/tenancy.py is compared (`same`), named as `changed`, or `added`."""
        pin = read_pin()
        names = {n for n, obj in vars(tenancy).items()
                 if inspect.isfunction(obj) and obj.__module__ == tenancy.__name__}
        names |= {"Control." + n for n, obj in vars(tenancy.Control).items() if inspect.isfunction(obj)}
        names |= {"TenantScope." + n for n, obj in vars(tenancy.TenantScope).items() if inspect.isfunction(obj)}
        self.assertEqual(sorted(names - set(pin["same"]) - set(pin["changed"]) - set(pin["added"])), [])

    def test_relay_only_tokens_listing_is_added_not_changed(self):
        """Control.tokens has no telemetry original (the operator CLI's listing), so it is `added`, not `changed`."""
        pin = read_pin()
        self.assertIn("Control.tokens", pin["added"])
        self.assertNotIn("Control.tokens", pin["changed"])
        self.assertEqual(set(pin["added"]) & (set(pin["same"]) | set(pin["changed"]) | set(pin["absent"])), set())

    def test_delete_tenant_is_vendored_as_changed(self):
        """R2 vendors telemetry's delete_tenant without its viewer/session deletes, so it is `changed`, not absent."""
        pin = read_pin()
        self.assertIn("Control.delete_tenant", pin["changed"])
        self.assertNotIn("Control.delete_tenant", pin["absent"])

    def test_absent_telemetry_functions_are_absent_here(self):
        pin = read_pin()
        for name in pin["absent"]:
            obj = tenancy
            for part in name.split("."):
                obj = getattr(obj, part, None)
            self.assertIsNone(obj, name)


class BehaviourParityTest(RelayCase):
    """The tenancy rules telemetry's tests pin, asserted here for the relay's copy."""

    def test_tenant_ids_and_rows(self):
        tid = self.control.add_tenant("Alpha")
        self.assertRegex(tid, r"^t_[0-9a-f]{16}$")
        self.assertEqual([t["id"] for t in self.control.tenants()], [tid])
        names = os.listdir(self.data_dir)
        self.assertIn("relay.sqlite3", names)
        self.assertEqual([n for n in names if not n.startswith("relay.sqlite3")], [])   # no per-tenant files
        self.assertEqual(tenancy.TENANT_ID_RE.pattern, r"^t_[0-9a-f]{16}$")

    def test_token_hash_only_revoke_and_disable(self):
        tid = self.control.add_tenant("Alpha")
        token = self.control.issue_token(tid, "relay", A1, host="h1")
        row = self.control.conn.execute("SELECT sha256 FROM tokens").fetchone()
        self.assertEqual(row[0], hashlib.sha256(token.encode()).hexdigest())
        info = self.control.lookup(token)
        self.assertEqual((info["tenant_id"], info["kind"], info["label"], info["host"]), (tid, "relay", A1, "h1"))
        self.control.disable_tenant(tid)
        self.assertIsNone(self.control.lookup(token))

    def test_tenant_comes_only_from_the_token(self):
        src = inspect.getsource(tenancy.scope_for)
        self.assertNotIn("QUERY_STRING", src)
        self.assertNotIn("wsgi.input", src)
        self.assertNotIn("PATH_INFO", src)


@unittest.skipUnless(os.environ.get("TELEMETRY_SRC"), "set TELEMETRY_SRC to a telemetry checkout at the pin")
class SourceParityTest(unittest.TestCase):
    def setUp(self):
        self.pin = read_pin()
        self.root = os.environ["TELEMETRY_SRC"]

    def original(self, path):
        with open(os.path.join(self.root, path), "rb") as fh:
            return fh.read()

    def test_files_match_the_pinned_hashes(self):
        for path, sha in self.pin["files"].items():
            self.assertEqual(hashlib.sha256(self.original(path)).hexdigest(), sha, path)

    def test_vendored_functions_match_after_substitutions(self):
        text = "\n".join(self.original(path).decode("utf-8") for path in sorted(self.pin["files"]))
        for name in self.pin["same"]:
            scope = text
            if "." in name:
                scope = extract(text, name.split(".")[0], "class")
            orig = extract(scope, name.split(".")[-1])
            obj = tenancy
            for part in name.split("."):
                obj = getattr(obj, part)
            ours = inspect.getsource(obj)
            for old, new in self.pin["subst"]:
                orig = orig.replace(old, new)
            self.assertEqual(normal(ours), normal(orig), name)

    def find(self, name):
        """The def of `name` (Class.method or function) in any pinned file, or None."""
        for path in sorted(self.pin["files"]):
            scope = self.original(path).decode("utf-8")
            if "." in name:
                scope = re.search(r"^class %s\b.*?(?=^\S|\Z)" % re.escape(name.split(".")[0]), scope, re.S | re.M)
                if scope is None:
                    continue
                scope = scope.group(0)
            if re.search(r"^ *def %s\b" % re.escape(name.split(".")[-1]), scope, re.M):
                return path
        return None

    def test_changed_functions_exist_in_telemetry(self):
        """A `changed` line names something telemetry really has (Vesper's PR #2 nit), like `absent` lines do."""
        self.assertEqual([n for n in self.pin["changed"] if self.find(n) is None], [])

    def test_added_functions_do_not_exist_in_telemetry(self):
        """An `added` line names something only the relay has."""
        self.assertEqual([n for n in self.pin["added"] if self.find(n) is not None], [])

    def test_absent_functions_exist_in_telemetry(self):
        """An `absent` line names something telemetry really has; otherwise the line documents nothing."""
        text = self.original("telemetry/store.py").decode("utf-8")
        for name in self.pin["absent"]:
            scope = text
            if "." in name:
                scope = extract(text, name.split(".")[0], "class")
            extract(scope, name.split(".")[-1])


def extract(text, func, keyword="def"):
    match = re.search(r"^( *)%s %s\b.*?(?=^\1(?:def |class |@)|^\S|\Z)" % (keyword, re.escape(func)), text,
                      re.S | re.M)
    assert match, func
    return match.group(0)


def normal(src):
    lines = [l for l in src.splitlines() if l.strip() and not l.strip().startswith("#")]
    indent = min(len(l) - len(l.lstrip()) for l in lines)
    return "\n".join(l[indent:].rstrip() for l in lines)


if __name__ == "__main__":
    unittest.main()
