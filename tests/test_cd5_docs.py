"""Corp deploy CD5 (relay side): the lines docs/operating.md owes IT (plan-cd5 r0; Codex rulings on CD1, CD2, CD4b).

- connect_timeout: the number IT is told to put in init's superuser file is the one the engine's company join is
  built on (companyjoin.RELAY_DB_CONNECT_TIMEOUT_S, with SYNTHETIC_SRC), init really carries it into both files,
  and the monitor's probe timeout is said to go above it.
- The systemd line says what the tests prove (ExecStartPre/ExecStart run for real; hardening by text only) and no
  longer claims an end-to-end release proof.
- One engine install per relay venv, and the checks that catch a mismatch, named as the code names them.
"""
import os
import re
import unittest

from relay import bootstrap
from tests.test_p3b_projects import engine

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def doc():
    with open(os.path.join(ROOT, "docs", "operating.md"), encoding="utf-8") as f:
        return f.read()


def section(text, title):
    start = text.index("\n## " + title)
    end = text.find("\n## ", start + 1)
    return text[start:end if end != -1 else None]


class ConnectTimeout(unittest.TestCase):
    def numbers(self):
        return {int(n) for n in re.findall(r"connect_timeout=(\d+)", doc())}

    def test_one_number_everywhere(self):
        self.assertEqual(len(self.numbers()), 1, self.numbers())

    def test_the_doc_states_inits_default(self):
        dep = section(doc(), "Deploy with Postgres")
        self.assertIn("`init` writes `connect_timeout=10` into both files it writes", dep)
        self.assertIn("A `connect_timeout` in `su.conninfo` is kept instead", dep)
        self.assertIn("By hand (below), put the same `connect_timeout=10` in both files", dep)

    def test_the_doc_number_is_inits_default(self):
        self.assertEqual(self.numbers(), {bootstrap.CONNECT_TIMEOUT_S})

    def test_init_does_carry_it(self):
        self.assertIn("connect_timeout", bootstrap.CARRIED)

    def test_probe_timeout_above_it(self):
        health = section(doc(), "Health check")
        self.assertIn("Set the monitor's probe\ntimeout above the database connect timeout (`connect_timeout=10`",
                      health)

    @unittest.skipUnless(engine(), "set SYNTHETIC_SRC to a noteling/synthetic checkout at the PROJECTS_PIN commit")
    def test_the_engine_is_built_on_the_same_number(self):
        from synthetics import companyjoin
        self.assertEqual(self.numbers(), {companyjoin.RELAY_DB_CONNECT_TIMEOUT_S})
        self.assertEqual(bootstrap.CONNECT_TIMEOUT_S, companyjoin.RELAY_DB_CONNECT_TIMEOUT_S)
        self.assertGreater(companyjoin.NET_TIMEOUT_S, companyjoin.RELAY_DB_CONNECT_TIMEOUT_S)
        self.assertIn("wait 30 s for the relay", doc())
        self.assertEqual(companyjoin.NET_TIMEOUT_S, 30.0)


class ReleaseProofWording(unittest.TestCase):
    def test_no_end_to_end_claim(self):
        self.assertNotIn("release proof runs end to end", doc())

    def test_says_what_the_tests_prove(self):
        d = doc()
        self.assertIn("the unit's `ExecStartPre`\n  and `ExecStart` lines run for real", d)
        self.assertIn("its hardening lines (user, confinement) are checked by text only", d)


class OneInstall(unittest.TestCase):
    def test_one_engine_per_venv_and_the_checks(self):
        pm = section(doc(), "Project memory (storage P3b; Postgres only)")
        self.assertIn("**One engine install per relay venv.**", pm)
        for word in ("`scripts/deploy-check.py engine`", "`404 projects_disabled`", '`"projects": "disabled"`',
                     "`pin_mismatch`"):
            with self.subTest(word=word):
                self.assertIn(word, pm)

    def test_the_named_checks_exist(self):
        """Each check the paragraph names is real: the deploy-check subcommand and the relay's refusal text."""
        with open(os.path.join(ROOT, "scripts", "deploy-check.py"), encoding="utf-8") as f:
            self.assertIn('"engine"', f.read())
        with open(os.path.join(ROOT, "relay", "projects.py"), encoding="utf-8") as f:
            src = f.read()
        self.assertIn('"projects_disabled"', src)
        self.assertIn("is missing or differs from PROJECTS_PIN", src)


if __name__ == "__main__":
    unittest.main()
