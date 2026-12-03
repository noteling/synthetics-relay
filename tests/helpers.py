"""Shared test helpers: call the relay WSGI app in-process with a settable clock."""
import io
import json
import shutil
import tempfile
import unittest
from datetime import datetime, timedelta, timezone

from relay.app import make_app
from relay.store import Control, TenantStore

T0 = datetime(2026, 12, 3, 12, 0, 0, tzinfo=timezone.utc)

A1 = "employee-" + "a1" * 16
A2 = "employee-" + "a2" * 16
A3 = "employee-" + "a3" * 16


def msg_id(n):
    return "message-%032x" % n


def q_id(n):
    return "question-%032x" % n


class Response(object):
    def __init__(self, status, headers, body):
        self.status = status
        self.code = int(status.split()[0])
        self.headers = dict(headers)
        self.body = body

    def json(self):
        return json.loads(self.body.decode("utf-8"))


def call(app, method, path, body=b"", headers=None, query=""):
    if isinstance(body, str):
        body = body.encode("utf-8")
    environ = {
        "REQUEST_METHOD": method, "PATH_INFO": path, "QUERY_STRING": query,
        "SERVER_NAME": "test", "SERVER_PORT": "80", "SERVER_PROTOCOL": "HTTP/1.1",
        "REMOTE_ADDR": "127.0.0.1", "wsgi.version": (1, 0), "wsgi.url_scheme": "http",
        "wsgi.input": io.BytesIO(body), "wsgi.errors": io.StringIO(), "wsgi.multithread": False,
        "wsgi.multiprocess": False, "wsgi.run_once": False, "CONTENT_LENGTH": str(len(body)),
    }
    if body:
        environ["CONTENT_TYPE"] = "application/x-ndjson"
    for key, value in (headers or {}).items():
        environ["HTTP_" + key.upper().replace("-", "_")] = value
    captured = {}

    def start_response(status, response_headers, exc_info=None):
        captured["status"] = status
        captured["headers"] = response_headers

    data = b"".join(app(environ, start_response))
    return Response(captured["status"], captured["headers"], data)


def bearer(token):
    return {"Authorization": "Bearer " + token}


def env(n, frm, to, kind="message", body="hello", **extra):
    e = {"v": 1, "id": msg_id(n), "from": frm, "to": to, "kind": kind,
         "sent_at": "2026-12-03T11:59:00.000000Z", "body": body}
    if kind == "question" and "question_id" not in extra:
        extra["question_id"] = q_id(n)
    e.update(extra)
    return e


class RelayCase(unittest.TestCase):
    """A fresh data dir and app per test; self.now moves the clock."""

    rate = 1000.0

    def setUp(self):
        self.now = T0
        self.data_dir = tempfile.mkdtemp(prefix="relay-test-")
        self.addCleanup(shutil.rmtree, self.data_dir, True)
        self.control = Control(self.data_dir)
        self.addCleanup(self.control.close)
        self.app = make_app(self.data_dir, clock=lambda: self.now, rate_per_s=self.rate, burst=self.rate)
        self.addCleanup(self.app.close)

    def advance(self, **kw):
        self.now = self.now + timedelta(**kw)

    def tenant(self, name, employees=(A1, A2, A3), routes=((A1, A2), (A2, A1))):
        tenant_id = self.control.add_tenant(name)
        tokens = {"tenant": tenant_id}
        for emp in employees:
            tokens[emp] = self.control.issue_token(tenant_id, "relay", emp, host="host-" + emp[-4:])
        for frm, to in routes:
            self.control.add_route(tenant_id, frm, to)
        return tokens

    def open_store(self, tenant_id):
        store = TenantStore(self.data_dir, tenant_id)
        self.addCleanup(store.close)
        return store

    def send(self, token, envelopes, raw=None):
        text = raw if raw is not None else "".join(json.dumps(e) + "\n" for e in envelopes)
        return call(self.app, "POST", "/v1/send", text, bearer(token))

    def send_ok(self, token, envelopes):
        resp = self.send(token, envelopes)
        self.assertEqual(resp.code, 200, resp.body)
        return resp.json()

    def inbox(self, token, query="limit=50"):
        resp = call(self.app, "GET", "/v1/inbox", headers=bearer(token), query=query)
        self.assertEqual(resp.code, 200, resp.body)
        return resp.json()

    def ack(self, token, items):
        text = "".join(json.dumps(i) + "\n" for i in items)
        resp = call(self.app, "POST", "/v1/ack", text, bearer(token))
        self.assertEqual(resp.code, 200, resp.body)
        return resp.json()

    def status(self, token, ids):
        resp = call(self.app, "GET", "/v1/status", headers=bearer(token), query="ids=" + ",".join(ids))
        self.assertEqual(resp.code, 200, resp.body)
        return resp.json()
