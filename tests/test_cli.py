"""Operator CLI: tenants, per-(employee, host) relay tokens (printed once, revoked via stdin), routes."""
import io
import shutil
import tempfile
import unittest

from relay import cli
from relay.storage.sqlite import SqliteStorage

from tests.helpers import A1, A2


def run(data, *argv, stdin=""):
    out = io.StringIO()
    cli.main(["--data", data] + list(argv), out=out, stdin=io.StringIO(stdin))
    return out.getvalue()


class CliTest(unittest.TestCase):
    def setUp(self):
        self.data = tempfile.mkdtemp(prefix="relay-cli-")
        self.addCleanup(shutil.rmtree, self.data, True)

    def test_tenant_token_route_lifecycle(self):
        tenant = run(self.data, "tenant", "add", "Alpha").strip()
        self.assertRegex(tenant, r"^t_[0-9a-f]{16}$")
        self.assertIn(tenant, run(self.data, "tenant", "list"))
        token = run(self.data, "token", "issue", tenant, "relay", A1, "--host", "mac-mini").strip()
        self.assertTrue(token.startswith("rly_relay_"))
        listing = run(self.data, "token", "list", tenant)
        self.assertIn(A1, listing)
        self.assertIn("mac-mini", listing)
        self.assertNotIn(token, listing)
        run(self.data, "route", "add", tenant, A1, A2, "--both")
        routes = run(self.data, "route", "list", tenant)
        self.assertIn("%s\t%s" % (A1, A2), routes)
        self.assertIn("%s\t%s" % (A2, A1), routes)
        run(self.data, "route", "remove", tenant, A2, A1)
        self.assertNotIn("%s\t%s" % (A2, A1), run(self.data, "route", "list", tenant))
        control = SqliteStorage(self.data)
        try:
            self.assertIsNotNone(control.lookup(token))
            run(self.data, "token", "revoke", stdin=token + "\n")
            self.assertIsNone(control.lookup(token))
        finally:
            control.close()

    def test_revoke_needs_stdin(self):
        with self.assertRaises(SystemExit):
            run(self.data, "token", "revoke", stdin="")

    def test_token_issue_needs_host(self):
        tenant = run(self.data, "tenant", "add", "Alpha").strip()
        with self.assertRaises(SystemExit):
            run(self.data, "token", "issue", tenant, "relay", A1)

    def test_sweep_runs(self):
        tenant = run(self.data, "tenant", "add", "Alpha").strip()
        self.assertIn(tenant, run(self.data, "sweep"))

    def test_serve_refuses_plain_http_public_url(self):
        with self.assertRaises(SystemExit):
            run(self.data, "serve", "--public-url", "http://relay.example")


if __name__ == "__main__":
    unittest.main()
