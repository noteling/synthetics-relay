"""Corp deploy CD5c (Codex ruling B, 12-12): grant-batch fits the corp upgrade sheet's order.

The sheet had IT run `grant-batch --company read --project P:write` after the project imports (laptop step 7). The
company import (step 10) then refused anyone whose bundle carries company write (the root's delegate) with
grant_conflict, all or nothing, and running the batch after step 10 instead lowered that person to read. Now:

c1  --company is optional, but at least one of --company/--project is required; neither is usage_error, nothing written.
c2  a batch never lowers a grant, company or project: write stays write, shown `kept write (asked read)`; the summary
    counts added / raised / kept / unchanged and names the per-grant command that lowers one on purpose.
c4  the revised order runs: project-only batch, company import whose bundle grants write, company read batch; and a
    rerun of either batch changes nothing.

With SYNTHETIC_SRC (the engine at PROJECTS_PIN) and the private cluster (RELAY_TEST_PG_BIN), like test_p4d_import.
"""
import unittest

from tests.helpers import A1, A2
from tests.test_cd4b_batch import write_csv
from tests.test_p4d_import import Import

ROWS = [("alpha", A1), ("beta", A2)]   # alpha holds company write in the host bundle (Import.setUp), beta nothing


class SheetOrder(Import):
    def setUp(self):
        Import.setUp(self)
        self.csv = write_csv(self.tmp, ROWS)
        self.cli("company", "add", self.t)
        self.cli("project", "add", self.t, "p1")

    def grants(self, name):
        E = self.E["service"]
        st = E.open_company(self.owner_dsn, self.t) if name == "company" else \
            E.open_server_project(self.owner_dsn, self.t, name)
        try:
            return {g["employee"]: g["mode"] for g in st.grants()}
        finally:
            st.close()

    def batch(self, *opts):
        return self.cli("grant-batch", self.t, "--employees", self.csv, *opts)

    def test_revised_sheet_order_runs_and_keeps_the_bundles_write(self):
        # step 7: project grants only; the company log is not touched, so step 10's import has nothing to conflict with
        out = self.batch("--project", "p1:write")
        self.assertIn("alpha\t%s\tp1\twrite\tgranted\n" % A1, out)
        self.assertNotIn("\tcompany\t", out)
        self.assertIn("granted 2 employees on p1=write\n", out)
        self.assertIn("added 2, raised 0, kept 0, unchanged 0\n", out)
        self.assertEqual(self.grants("company"), {})
        # step 10: the company import, its bundle granting alpha write
        self.assertIn("\tgrants 1\t", self.imp())
        self.assertEqual(self.grants("company"), {A1: "write"})
        # after step 10: the company read batch keeps alpha's write and adds beta's read
        out = self.batch("--company", "read")
        self.assertIn("alpha\t%s\tcompany\tread\tkept write (asked read)\n" % A1, out)
        self.assertIn("beta\t%s\tcompany\tread\tgranted\n" % A2, out)
        self.assertIn("added 1, raised 0, kept 1, unchanged 0\n", out)
        self.assertIn("to lower one on purpose: python -m relay --pg-conninfo-file ", out)
        self.assertIn(" company grant %s EMPLOYEE read" % self.t, out)
        self.assertEqual(self.grants("company"), {A1: "write", A2: "read"})
        self.assertEqual(self.grants("p1"), {A1: "write", A2: "write"})

    def test_a_rerun_of_either_batch_changes_nothing(self):
        self.batch("--project", "p1:write")
        self.imp()
        self.batch("--company", "read")
        before = (self.grants("company"), self.grants("p1"))
        again = self.batch("--project", "p1:write")
        self.assertEqual(again.count("\tunchanged\n"), 2, again)
        self.assertIn("added 0, raised 0, kept 0, unchanged 2\n", again)
        again = self.batch("--company", "read")
        self.assertIn("alpha\t%s\tcompany\tread\tkept write (asked read)\n" % A1, again)
        self.assertIn("beta\t%s\tcompany\tread\tunchanged\n" % A2, again)
        self.assertIn("added 0, raised 0, kept 1, unchanged 1\n", again)
        self.assertEqual((self.grants("company"), self.grants("p1")), before)

    def test_company_read_batch_after_the_import_never_lowers(self):
        # the downgrade the old sheet's alternative order caused (CD4b printed `changed from write`)
        self.imp()
        out = self.batch("--company", "read")
        self.assertNotIn("changed from write", out)
        self.assertEqual(self.grants("company"), {A1: "write", A2: "read"})

    def test_a_project_grant_is_never_lowered_either(self):
        self.cli("project", "grant", self.t, "p1", A1, "write")
        out = self.batch("--project", "p1:read")
        self.assertIn("alpha\t%s\tp1\tread\tkept write (asked read)\n" % A1, out)
        self.assertIn("beta\t%s\tp1\tread\tgranted\n" % A2, out)
        self.assertIn(" project grant %s P EMPLOYEE read" % self.t, out)
        self.assertEqual(self.grants("p1"), {A1: "write", A2: "read"})
        out = self.batch("--project", "p1:write")   # raising still works
        self.assertIn("beta\t%s\tp1\twrite\tchanged from read\n" % A2, out)
        self.assertIn("added 0, raised 1, kept 0, unchanged 1\n", out)
        self.assertEqual(self.grants("p1"), {A1: "write", A2: "write"})

    def test_lowering_on_purpose_is_the_per_grant_path(self):
        self.imp()
        self.cli("company", "grant", self.t, A1, "read")
        self.assertEqual(self.grants("company"), {A1: "read"})

    def test_neither_option_is_a_usage_error_and_writes_nothing(self):
        with self.assertRaises(SystemExit) as cm:
            self.batch()
        msg = str(cm.exception)
        self.assertIn("usage_error", msg)
        self.assertIn("give --company MODE, --project NAME:MODE, or both", msg)
        self.assertIn("nothing was granted", msg)
        self.assertEqual((self.grants("company"), self.grants("p1")), ({}, {}))

    def test_the_old_sheet_order_is_what_jammed_step_10(self):
        # why the sheet changed: a company read grant made before the import makes the import refuse, all or nothing
        self.batch("--company", "read", "--project", "p1:write")
        self.refused("grant_conflict", "company", "import", self.t, self.bundle, "--by", "david")
        self.assertEqual(self.grants("company"), {A1: "read", A2: "read"})


if __name__ == "__main__":
    unittest.main()
