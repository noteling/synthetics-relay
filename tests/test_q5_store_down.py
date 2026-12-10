"""Storage P3b follow-up q5: a relay whose database cannot serve answers 503 on every route, not 500.

The token check (tenancy.scope_for -> control.lookup) is the first database call of every request, so with the
database stopped every route used to fail there with a driver exception and the WSGI server's bare 500. Now a
connection-level driver error (psycopg.OperationalError: the server is gone, the connection was terminated, the
socket is missing) anywhere in a request answers 503 with Retry-After; the mail routes say "store unavailable" and
the project routes keep their own shape, project_store_unavailable. Neither the answer nor stderr carries the
driver's message, which can name the host and the login. Any other driver error (a programming error, a constraint)
is still the server's 500: it is a bug, not an outage. When the database is back, the next request reconnects.
"""
import io
import json
import sys
import unittest
from unittest import mock

from relay.storage import postgres as pg_backend
from tests.helpers import A1, A2, RelayCase, bearer, call

psycopg = pg_backend.psycopg


def quiet_call(app, *args, **kw):
    """call() with stderr captured: (response, stderr text)."""
    err = io.StringIO()
    real, sys.stderr = sys.stderr, err
    try:
        return call(app, *args, **kw), err.getvalue()
    finally:
        sys.stderr = real


@unittest.skipIf(psycopg is None, "psycopg is not installed (the 503 maps a psycopg error)")
class StoreErrorMapping(RelayCase):
    """SQLite app with one control call made to raise a psycopg error: each database step of a request is covered."""

    def setUp(self):
        super().setUp()
        self.toks = self.tenant("acme")

    def _down(self, method_name, exc):
        return mock.patch.object(self.app.control, method_name, side_effect=exc)

    def check_503(self, resp, err, code):
        self.assertEqual(resp.code, 503, resp.body)
        self.assertEqual(resp.json()["error"], code)
        self.assertEqual(resp.headers.get("Retry-After"), "5")
        for text in (resp.body.decode("utf-8"), err):
            self.assertNotIn("secret-host", text)
            self.assertNotIn("Traceback", text)
        self.assertIn("OperationalError", err)

    def test_token_lookup_down_is_503_on_a_mail_route(self):
        with self._down("lookup", psycopg.OperationalError("connection to server at secret-host failed")):
            resp, err = quiet_call(self.app, "GET", "/v1/status", headers=bearer(self.toks[A1]))
        self.check_503(resp, err, "store unavailable")

    def test_token_lookup_down_is_503_on_a_project_route(self):
        with self._down("lookup", psycopg.OperationalError("connection to server at secret-host failed")):
            resp, err = quiet_call(self.app, "GET", "/v1/project", headers=bearer(self.toks[A1]))
        self.check_503(resp, err, "project_store_unavailable")

    def test_each_later_step_down_is_503(self):
        for step in ("check_clock", "rate_take", "touch"):
            with self.subTest(step=step):
                self.app._clock_checked = None     # the clock check runs at most once a minute
                with self._down(step, psycopg.OperationalError("server at secret-host closed the connection")):
                    resp, err = quiet_call(self.app, "GET", "/v1/inbox", headers=bearer(self.toks[A2]))
                self.check_503(resp, err, "store unavailable")
        resp = call(self.app, "GET", "/v1/inbox", headers=bearer(self.toks[A2]))
        self.assertEqual(resp.code, 200, resp.body)

    def test_a_driver_error_that_is_not_an_outage_still_raises(self):
        with self._down("lookup", psycopg.ProgrammingError("syntax error")):
            with self.assertRaises(psycopg.ProgrammingError):
                quiet_call(self.app, "GET", "/v1/status", headers=bearer(self.toks[A1]))

    def test_an_unknown_token_is_still_401(self):
        resp = call(self.app, "GET", "/v1/status", headers=bearer("r1_" + "x" * 43))
        self.assertEqual(resp.code, 401)


class StoreDownOnPostgres(RelayCase):
    """The real thing on the private cluster: the app's connection is terminated and the server is unreachable."""

    backend = "postgres"

    def setUp(self):
        super().setUp()
        from tests import pgcluster
        self.cluster = pgcluster.cluster()
        self.toks = self.tenant("acme")
        resp = call(self.app, "GET", "/v1/inbox", headers=bearer(self.toks[A1]))
        self.assertEqual(resp.code, 200, resp.body)      # the app's connection is open

    def _terminate_app_connections(self):
        with self.cluster.connect("postgres") as conn:
            conn.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = %s",
                         (pg_backend.APP_ROLE,))

    def test_database_gone_is_503_then_recovers(self):
        storage = self.app.control
        good = storage.conninfo
        storage.conninfo = "host=/nonexistent-q5-secret-host dbname=secretdb user=relay_app"
        self._terminate_app_connections()
        for method, path in (("GET", "/v1/status"), ("GET", "/v1/inbox"), ("GET", "/v1/project")):
            with self.subTest(path=path):
                resp, err = quiet_call(self.app, method, path, headers=bearer(self.toks[A1]))
                self.assertEqual(resp.code, 503, resp.body)
                self.assertEqual(resp.headers.get("Retry-After"), "5")
                for text in (resp.body.decode("utf-8"), err):
                    self.assertNotIn("secretdb", text)
                    self.assertNotIn("nonexistent", text)
                    self.assertNotIn("Traceback", text)
        storage.conninfo = good
        resp = call(self.app, "GET", "/v1/inbox", headers=bearer(self.toks[A1]))
        self.assertEqual(resp.code, 200, resp.body)

    def test_terminated_connection_is_503_once_then_reconnects(self):
        self._terminate_app_connections()
        resp, err = quiet_call(self.app, "GET", "/v1/status", headers=bearer(self.toks[A1]))
        self.assertEqual(resp.code, 503, resp.body)
        self.assertEqual(resp.json()["error"], "store unavailable")
        resp = call(self.app, "GET", "/v1/inbox", headers=bearer(self.toks[A1]))
        self.assertEqual(resp.code, 200, resp.body)


if __name__ == "__main__":
    unittest.main()
