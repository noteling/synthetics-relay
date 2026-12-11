"""WSGI app. Plain callable: tests call it in-process; `serve` runs it under waitress behind a TLS proxy.

Every route needs a `relay` bearer token. The tenant and the employee come only from that token
(tenancy.scope_for); no handler reads a tenant or sender from the URL, query or body. The project memory routes
(/v1/project..., /v1/runs/...; storage P3b) are relay/projects.py: the same token, clock and rate checks, then the
engine's projectservice on a Postgres relay, 404 projects_disabled otherwise.
"""
from __future__ import annotations

import json
import os
import re
import secrets
import socket
import sys
import threading
import time
from collections import namedtuple
from datetime import datetime, timezone
from urllib.parse import parse_qs

from . import projects, tenancy
from .core import LEASE_S, MAILBOX_CAP, MESSAGE_RE, check_lease
from .storage import open_storage
from .storage.postgres import psycopg

# q5: a database that cannot serve (the server is gone, the connection was terminated, the socket is missing) is an
# outage: 503 with Retry-After on every route, never the server's bare 500. Any other driver error stays a 500 (a bug).
STORE_DOWN = (psycopg.OperationalError,) if psycopg is not None else ()

MAX_ENVELOPES = 50
MAX_BYTES = 512 * 1024
MAX_ACKS = 200
MAX_IDS = 50
PAGE_RE = re.compile(r"^p[0-9]{1,18}$")

Route = namedtuple("Route", "method path handler auth")


class HTTPError(Exception):
    def __init__(self, status, message, headers=None):
        Exception.__init__(self, message)
        self.status = status
        self.headers = headers or []


STATUS = {200: "200 OK", 400: "400 Bad Request", 401: "401 Unauthorized", 403: "403 Forbidden",
          404: "404 Not Found", 405: "405 Method Not Allowed", 409: "409 Conflict", 411: "411 Length Required",
          413: "413 Payload Too Large", 415: "415 Unsupported Media Type", 429: "429 Too Many Requests",
          500: "500 Internal Server Error", 503: "503 Service Unavailable"}

# P0 r1 §7 (A1): fault hooks for the acceptance harness (scripts/acceptance.py) only. `serve` fills App.faults from
# these variables (each names a marker file) and refuses them without --insecure-dev; make_app never reads them.
# A hook fires once per copy: right after the pickup (or send) transaction commits, the copy writes the marker
# (the ids it just leased or stored, and its pid) and that request waits, so the harness can SIGKILL the copy
# between the commit and the response.
# Storage P6 (PA1, scripts/acceptance_projects.py): project_append fires the same way after a POST
# /v1/project/<p>/append answered 200 with new entries (its committed ids); a keyed replay commits nothing and never
# fires it. Company-log appends are the owner's CLI in PA1 and have no hook.
FAULT_ENV = (("pickup", "RELAY_TEST_PAUSE_AFTER_PICKUP"), ("send", "RELAY_TEST_PAUSE_AFTER_SEND"),
             ("project_append", "RELAY_TEST_PAUSE_AFTER_PROJECT_APPEND"))
PROJECT_APPEND_RE = re.compile(r"^/v1/project/[^/]+/append$")

# P0 r1 §5 (Q6): a copy whose clock is more than this far from the database's stops serving until it is back.
MAX_SKEW_S = 5.0
CLOCK_CHECK_EVERY_S = 60.0


def _length(environ, limit, what="body"):
    """The declared length, checked before anything is read; a negative length never reads."""
    try:
        length = int(environ.get("CONTENT_LENGTH") or "")
    except ValueError:
        raise HTTPError(411, "content length required")
    if length < 0:
        raise HTTPError(400, "content length must not be negative")
    if length > limit:
        raise HTTPError(413, "%s larger than %d bytes" % (what, limit))
    return length


def _ndjson(environ, max_lines):
    length = _length(environ, MAX_BYTES, "batch")
    ctype = (environ.get("CONTENT_TYPE") or "application/x-ndjson").split(";")[0].strip()
    if ctype not in ("application/x-ndjson", "application/json"):
        raise HTTPError(415, "use application/x-ndjson")
    try:
        text = environ["wsgi.input"].read(length).decode("utf-8")
    except UnicodeDecodeError:
        raise HTTPError(400, "body is not UTF-8")
    lines = [line.rstrip("\r") for line in text.split("\n") if line.strip()]
    if len(lines) > max_lines:
        raise HTTPError(413, "batch has more than %d lines" % max_lines)
    return lines


def _query(environ):
    return {k: v[-1] for k, v in parse_qs(environ.get("QUERY_STRING", ""), keep_blank_values=True).items()}


def _send(app, scope, environ):
    lines = _ndjson(environ, MAX_ENVELOPES)
    res = scope.store.send(lines, scope.token["label"], app.clock(), app.mailbox_cap)
    app.fault("send", [r["id"] for r in res["results"] if r.get("result") == "accepted"])
    return res


def _inbox(app, scope, environ):
    q = _query(environ)
    try:
        limit = int(q.get("limit", "50"))
    except ValueError:
        raise HTTPError(400, "limit must be 1-50")
    if not 1 <= limit <= 50:
        raise HTTPError(400, "limit must be 1-50")
    after = 0
    if "page" in q:
        if not PAGE_RE.fullmatch(q["page"]):
            raise HTTPError(400, "bad page cursor")
        after = int(q["page"][1:])
    res = scope.store.inbox(scope.token["label"], limit, after, app.clock(), lease_s=app.lease_s,
                            holder=app.copy_id)
    app.fault("pickup", [e["id"] for e in res["envelopes"]])
    return res


def _ack(app, scope, environ):
    items = []
    for line in _ndjson(environ, MAX_ACKS):
        try:
            items.append(json.loads(line))
        except ValueError:
            items.append(None)
    return scope.store.ack(items, scope.token["label"], app.clock())


def _status(app, scope, environ):
    ids = [i for i in _query(environ).get("ids", "").split(",") if i]
    if not ids or len(ids) > MAX_IDS or not all(MESSAGE_RE.fullmatch(i) for i in ids):
        raise HTTPError(400, "ids: 1-%d message ids, comma separated" % MAX_IDS)
    return scope.store.status(ids, scope.token["label"])


ROUTES = [
    Route("POST", "/v1/send", _send, "relay"),
    Route("GET", "/v1/inbox", _inbox, "relay"),
    Route("POST", "/v1/ack", _ack, "relay"),
    Route("GET", "/v1/status", _status, "relay"),
]


class App(object):
    """One relay copy. Every bit of state is in the storage (P0 r1 §1): several copies on one database share the
    leases, the rate limit and the mailboxes. clock is the copy's time for the mail rules (tests set a fake one);
    wall is the real time compared with the database's (§5), checked at most once a minute."""

    def __init__(self, data_dir, clock=None, rate_per_s=20.0, burst=20.0, mailbox_cap=MAILBOX_CAP, storage=None,
                 lease_s=LEASE_S, copy_id=None, wall=None):
        self.data_dir = data_dir
        self.control = storage if storage is not None else open_storage(data_dir)
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.wall = wall or (lambda: datetime.now(timezone.utc))
        self.rate, self.burst = float(rate_per_s), float(burst)
        self.mailbox_cap = mailbox_cap
        self.lease_s = check_lease(lease_s)
        self.copy_id = copy_id or "%s:%d:%s" % (socket.gethostname()[:40], os.getpid(), secrets.token_hex(4))
        self._clock_lock = threading.Lock()
        self._clock_checked = None
        self._skew = 0.0
        self.faults = {}
        self.fault_release = threading.Event()
        self._fault_lock = threading.Lock()
        self._faults_fired = set()
        self.projects = projects.Mount(self.control)  # storage P3b: /v1/project... and /v1/runs/...

    def fault(self, kind, ids):
        """A1 test hook (FAULT_ENV): no-op unless serve set faults[kind] and this request committed some ids."""
        path = self.faults.get(kind)
        if not path or not ids:
            return
        with self._fault_lock:
            if kind in self._faults_fired:
                return
            self._faults_fired.add(kind)
        tmp = "%s.%d.tmp" % (path, os.getpid())
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump({"kind": kind, "ids": list(ids), "pid": os.getpid(), "copy_id": self.copy_id}, fh)
        os.replace(tmp, path)
        self.fault_release.wait()

    def skew(self, force=False):
        """Seconds between this copy's wall clock and the database's, measured at most once a minute."""
        with self._clock_lock:
            mono = time.monotonic()
            if force or self._clock_checked is None or mono - self._clock_checked >= CLOCK_CHECK_EVERY_S:
                self._skew = self.control.check_clock(self.wall())
                self._clock_checked = mono
            return self._skew

    def close(self):
        self.control.close()

    def __call__(self, environ, start_response):
        status, body, headers = self.handle(environ)
        data = json.dumps(body).encode("utf-8")
        headers = [("Content-Type", "application/json")] + headers + [
            ("Content-Length", str(len(data))), ("Cache-Control", "no-store"), ("X-Content-Type-Options", "nosniff")]
        start_response(STATUS.get(status) or "%d Error" % status, headers)
        return [data]

    def handle(self, environ):
        path = environ.get("PATH_INFO") or "/"
        method = environ.get("REQUEST_METHOD", "GET")
        if projects.is_project_path(path):
            # Project memory (P3b): the engine's contract decides the method and the route; same auth as below.
            route = Route(method, path, None, "relay")
        else:
            matches = [r for r in ROUTES if r.path == path]
            if not matches:
                return 404, {"error": "not found"}, []
            route = next((r for r in matches if r.method == method), None)
            if route is None:
                return 405, {"error": "method not allowed"}, [("Allow", ", ".join(r.method for r in matches))]
        try:
            return self._serve(environ, route, method, path)
        except STORE_DOWN as exc:
            # The class name only: a driver's message can name the host and the login.
            sys.stderr.write("relay: store unavailable (%s)\n" % type(exc).__name__)
            if route.handler is None:
                return 503, {"error": "project_store_unavailable",
                             "message": "the project store could not serve this call"}, [("Retry-After", "5")]
            return 503, {"error": "store unavailable"}, [("Retry-After", "5")]

    def _serve(self, environ, route, method, path):
        try:
            scope = tenancy.scope_for(environ, self.control, route.auth, self.clock())
        except tenancy.AuthError as exc:
            headers = [("WWW-Authenticate", "Bearer")] if exc.status == 401 else []
            return exc.status, {"error": str(exc)}, headers
        try:
            if abs(self.skew()) > MAX_SKEW_S:
                return 503, {"error": "clock skew: this relay copy's clock and the database's differ by more "
                                      "than %d seconds" % MAX_SKEW_S}, [("Retry-After", "60")]
            now = self.clock()
            wait = self.control.rate_take(scope.token["token_id"], now, self.rate, self.burst)
            if wait:
                return 429, {"error": "rate limited"}, [("Retry-After", str(wait))]
            self.control.touch(scope.token["token_id"], now)
            if route.handler is None:
                status, payload, headers = self.projects.serve(scope, method, path, environ, _query(environ),
                                                               MAX_BYTES)
                if (status == 200 and method == "POST" and PROJECT_APPEND_RE.match(path)
                        and isinstance(payload, dict) and not payload.get("replayed")):
                    self.fault("project_append", list(payload.get("ids") or []))
                return status, payload, headers
            scope.store.sweep(now)
            return 200, route.handler(self, scope, environ), []
        except HTTPError as exc:
            return exc.status, {"error": str(exc)}, exc.headers
        finally:
            scope.close()


def make_app(data_dir, clock=None, rate_per_s=20.0, burst=20.0, mailbox_cap=MAILBOX_CAP, storage=None,
             lease_s=LEASE_S):
    return App(data_dir, clock=clock, rate_per_s=rate_per_s, burst=burst, mailbox_cap=mailbox_cap, storage=storage,
               lease_s=lease_s)
