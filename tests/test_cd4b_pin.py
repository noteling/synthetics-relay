"""Corp deploy CD4b part B (plan-cd4b r0, Codex GO 12-12; pin rule h1 conditions 3 and 6).

GET /v1/health also lists `pin_files` (PROJECTS_PIN's {file: sha256}, null when the pin is unreadable) and
`engine_version` (the installed engine's synthetics.__version__, null when there is none), so a laptop's
`synthetics company join` can check it runs the code the relay pins (companyjoin.pin_check). The relay's own pin check
uses the engine's companyjoin.pinned_differences, the one hash of pinned files; only when the installed engine has
none (older than CD4, so it can never match a pin that lists companyjoin.py) does it use its own copy, which must
give the same answers. With SYNTHETIC_SRC: the copy agrees with the engine on every case, the engine accepts this
relay's real health body, and a person's folder from `token issue-batch` passes the engine's token-dir checks.
"""
import hashlib
import io
import os
import shutil
import sys
import tempfile
import types
import unittest
from unittest import mock

from relay import cli, projects
from tests.helpers import RelayCase
from tests.test_cd2_health import health
from tests.test_cd4b_batch import ROWS, write_csv
from tests.test_p3b_projects import SRC, engine


def write(root, name, data):
    path = os.path.join(root, *name.split("/"))
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as fh:
        fh.write(data)
    return path


def sha(data):
    return hashlib.sha256(data).hexdigest()


def fake_engine(version="9.9.9", differ=None):
    """sys.modules entries for an engine whose __version__ is version and whose pinned_differences answers differ
    (None: no companyjoin module at all, an engine older than CD4)."""
    pkg = types.ModuleType("synthetics")
    pkg.__path__ = []
    pkg.__version__ = version
    mods = {"synthetics": pkg}
    if differ is None:
        mods["synthetics.companyjoin"] = None          # import fails with ImportError
    else:
        cj = types.ModuleType("synthetics.companyjoin")
        cj.calls = []

        def pinned_differences(root, files):
            cj.calls.append((root, dict(files)))
            return list(differ)
        cj.pinned_differences = pinned_differences
        mods["synthetics.companyjoin"] = cj
        pkg.companyjoin = cj
    return mods


class PinFilesInHealth(RelayCase):
    def setUp(self):
        super().setUp()
        self.app.health_cache_s = 0

    def test_lists_the_pinned_files(self):
        resp, body = health(self.app)
        self.assertEqual(resp.code, 200, resp.body)
        commit, files = projects.read_pin()
        self.assertEqual(body["pin"], commit)
        self.assertEqual(body["pin_files"], files)
        self.assertIn("synthetics/companyjoin.py", body["pin_files"])

    def test_unreadable_pin_has_no_files(self):
        with mock.patch.object(projects, "read_pin", side_effect=ValueError("bad pin")):
            resp, body = health(self.app)
        self.assertEqual(resp.code, 200)
        self.assertIsNone(body["pin"])
        self.assertIsNone(body["pin_files"])

    def test_engine_version_of_the_installed_engine(self):
        with mock.patch.dict(sys.modules, fake_engine("7.8.9", [])):
            _, body = health(self.app)
        self.assertEqual(body["engine_version"], "7.8.9")

    def test_engine_version_null_without_an_engine(self):
        with mock.patch.dict(sys.modules, {"synthetics": None}):
            _, body = health(self.app)
        self.assertIsNone(body["engine_version"])

    def test_engine_version_null_when_not_a_string(self):
        with mock.patch.dict(sys.modules, fake_engine(None, [])):
            self.assertIsNone(projects.engine_version())
        with mock.patch.dict(sys.modules, fake_engine(7, [])):
            self.assertIsNone(projects.engine_version())


class CheckEngineUsesTheEngine(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="cd4b-pin-")
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_delegates_to_the_engines_pinned_differences(self):
        mods = fake_engine("1.0", ["synthetics/z.py"])
        with mock.patch.dict(sys.modules, mods):
            # every file here is fine for the relay's copy: only the engine's answer can make it fail
            write(self.tmp, "synthetics/z.py", b"z\n")
            got = projects.check_engine(self.tmp, {"synthetics/z.py": sha(b"z\n")})
        self.assertEqual(got, "synthetics/z.py is missing or differs from PROJECTS_PIN")
        self.assertEqual(mods["synthetics.companyjoin"].calls, [(self.tmp, {"synthetics/z.py": sha(b"z\n")})])

    def test_engine_says_none_differ(self):
        with mock.patch.dict(sys.modules, fake_engine("1.0", [])):
            self.assertIsNone(projects.check_engine(self.tmp, {"synthetics/gone.py": "0" * 64}))

    def test_several_differences_are_counted(self):
        with mock.patch.dict(sys.modules, fake_engine("1.0", ["synthetics/a.py", "synthetics/b.py",
                                                              "synthetics/c.py"])):
            got = projects.check_engine(self.tmp, {})
        self.assertEqual(got, "synthetics/a.py is missing or differs from PROJECTS_PIN (and 2 more)")

    def test_an_engine_older_than_cd4_uses_the_relays_copy(self):
        write(self.tmp, "synthetics/a.py", b"x = 1\n")
        files = {"synthetics/a.py": sha(b"x = 1\n")}
        with mock.patch.dict(sys.modules, fake_engine("0.1.0", None)):
            self.assertIs(projects.pinned_differences_fn(), projects._pinned_differences)
            self.assertIsNone(projects.check_engine(self.tmp, files))
            self.assertEqual(projects.check_engine(self.tmp, {"synthetics/a.py": "0" * 64}),
                             "synthetics/a.py is missing or differs from PROJECTS_PIN")

    def test_the_relays_copy(self):
        good = sha(b"x = 1\n")
        write(self.tmp, "synthetics/a.py", b"x = 1\n")
        write(self.tmp, "synthetics/c.py", b"y\n")
        os.makedirs(os.path.join(self.tmp, "synthetics", "d.py"))      # unreadable as a file: a difference
        files = {"synthetics/d.py": good, "synthetics/c.py": good, "synthetics/b.py": good,
                 "synthetics/a.py": good}                                   # not in name order: the answer is sorted
        self.assertEqual(projects._pinned_differences(self.tmp, files),
                         ["synthetics/b.py", "synthetics/c.py", "synthetics/d.py"])
        self.assertEqual(projects._pinned_differences(self.tmp, {"synthetics/a.py": good}), [])


@unittest.skipUnless(engine(), "set SYNTHETIC_SRC to a noteling/synthetic checkout at the PROJECTS_PIN commit")
class WithTheEngine(RelayCase):
    def setUp(self):
        super().setUp()
        from synthetics import companyjoin
        self.cj = companyjoin
        self.app.health_cache_s = 0
        self.tmp = tempfile.mkdtemp(prefix="cd4b-pinsrc-")
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_the_engine_function_is_used(self):
        self.assertIs(projects.pinned_differences_fn(), self.cj.pinned_differences)

    def test_the_relays_copy_agrees_with_the_engine(self):
        good, other = sha(b"x = 1\n"), sha(b"other\n")
        write(self.tmp, "synthetics/a.py", b"x = 1\n")
        write(self.tmp, "synthetics/sub/c.py", b"y\n")
        os.makedirs(os.path.join(self.tmp, "synthetics", "d.py"))
        cases = [{}, {"synthetics/a.py": good}, {"synthetics/a.py": other}, {"synthetics/b.py": good},
                 {"synthetics/sub/c.py": good}, {"synthetics/d.py": good},
                 {"synthetics/a.py": good, "synthetics/b.py": good, "synthetics/sub/c.py": sha(b"y\n"),
                  "synthetics/d.py": good}]
        for files in cases:
            self.assertEqual(projects._pinned_differences(self.tmp, files),
                             self.cj.pinned_differences(self.tmp, files), files)
        _commit, pinned = projects.read_pin()
        self.assertEqual(projects._pinned_differences(SRC, pinned), [])
        self.assertEqual(self.cj.pinned_differences(SRC, pinned), [])

    def test_the_engine_accepts_this_relays_health(self):
        resp, body = health(self.app)
        self.assertEqual(resp.code, 200, resp.body)
        self.assertEqual(body["engine_version"], sys.modules["synthetics"].__version__)
        self.cj.pin_check(body, root=self.cj.engine_root())            # raises JoinError on any difference
        self.cj.pin_check(body, root=__import__("pathlib").Path(SRC))

    def test_the_engine_refuses_a_health_with_a_changed_pin(self):
        _, body = health(self.app)
        name = sorted(body["pin_files"])[0]
        body["pin_files"][name] = "0" * 64
        with self.assertRaises(self.cj.JoinError) as cm:
            self.cj.pin_check(body, root=self.cj.engine_root())
        self.assertEqual(cm.exception.code, "pin_mismatch")

    def test_an_issue_batch_folder_passes_the_engines_token_checks(self):
        t = self.control.add_tenant("acme")
        csv = write_csv(self.tmp, ROWS)
        d = os.path.join(self.tmp, "out")
        cli.main(["--data", self.data_dir, "token", "issue-batch", t, "--employees", csv, "--out-dir", d],
                 out=io.StringIO(), stdin=io.StringIO(""))
        from pathlib import Path
        for person, e in ROWS:
            folder = self.cj.check_token_dir(os.path.join(d, person))
            token = self.cj.read_token(folder / (e + self.cj.TOKEN_SUFFIX))
            info = self.control.lookup(token)
            self.assertEqual((info["tenant_id"], info["label"], info["host"]), (t, e, person))
        self.assertIsInstance(folder, Path)


if __name__ == "__main__":
    unittest.main()
