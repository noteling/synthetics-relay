"""Storage P5c (relay, ruling b1): the test cluster gets an owner file before initdb, in a directory named by a prefix.

The engine's tests/pgreap.py (noteling/synthetic, storage P5c) reaps a test cluster only by its owner.json: the pid
and start time of the test process that made it. A test process that is killed never runs its exit hook, so without
the file such a cluster could be removed only by its name. tests/pgcluster.py writes the same file, in the same
format, so `python -m tests.pgreap --prefix rpg` run from an engine checkout reaps the relay's clusters too.
"""
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from tests import pgcluster


def start_time(pid):
    res = subprocess.run(["ps", "-o", "lstart=", "-p", str(pid)], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                         stderr=subprocess.DEVNULL, text=True)
    return " ".join(res.stdout.split()) or None


class ClusterOwnerFile(unittest.TestCase):

    def test_owner_file_before_initdb_and_prefix_used(self):
        self.addCleanup(os.umask, os.umask(0o022))  # a permissive umask must not widen owner.json
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        area, bindir = Path(temp.name) / "area", Path(temp.name) / "bin"
        area.mkdir()
        bindir.mkdir()
        initdb = bindir / "initdb"
        # initdb -D <root>/data ...: note whether owner.json already exists, then fail (no real Postgres here)
        initdb.write_text('#!/bin/sh\nR=$(dirname "$2")\n[ -f "$R/owner.json" ] && cp "$R/owner.json" "$R/seen"\n'
                          'exit 1\n')
        initdb.chmod(0o700)
        with mock.patch.object(pgcluster, "TMP", str(area)), mock.patch.object(pgcluster.atexit, "register"), \
                mock.patch.dict(os.environ, {"RELAY_TEST_PG_PREFIX": "rpgq"}):
            with self.assertRaises(RuntimeError):
                pgcluster.Cluster(str(bindir))
        roots = list(area.iterdir())
        self.assertEqual([r.name[:4] for r in roots], ["rpgq"])
        seen = json.loads((roots[0] / "seen").read_text())
        self.assertEqual(seen["pid"], os.getpid())
        self.assertEqual(seen["started"], start_time(os.getpid()))
        self.assertRegex(seen["created"], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")
        self.assertEqual(oct((roots[0] / "owner.json").stat().st_mode & 0o777), oct(0o600))
        self.assertEqual(oct(roots[0].stat().st_mode & 0o777), oct(0o700))

    def test_default_prefix_is_rpg(self):
        env = dict(os.environ)
        env.pop("RELAY_TEST_PG_PREFIX", None)
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertEqual(pgcluster.prefix(), "rpg")

    def test_bad_prefix_refused_before_any_directory(self):
        for bad in ("Bad-1", "", "abcdefg", "../x", "rp9"):
            temp = tempfile.TemporaryDirectory()
            self.addCleanup(temp.cleanup)
            with mock.patch.object(pgcluster, "TMP", temp.name), mock.patch.object(pgcluster.atexit, "register"), \
                    mock.patch.dict(os.environ, {"RELAY_TEST_PG_PREFIX": bad}):
                with self.assertRaises(RuntimeError, msg=bad) as cm:
                    pgcluster.Cluster("/nonexistent")
            self.assertIn("RELAY_TEST_PG_PREFIX", str(cm.exception))
            self.assertEqual(list(Path(temp.name).iterdir()), [], bad)


if __name__ == "__main__":
    unittest.main()
