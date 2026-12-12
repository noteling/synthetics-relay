"""Project memory routes (storage P3b; P0 r0 3.3, ruling D1): /v1/project... and /v1/runs/... on the relay, and the
company log's /v1/company... (storage P4b1).

The relay does not know project memory. It mounts the engine's ``synthetics.projectservice.dispatch`` (the engine's
RemoteProject is the client of exactly that contract) and adds only what every relay route has: the relay token
(tenant and employee come from it, never from the URL, query or body), the clock check, the rate bucket per token,
and the request cap (MAX_BYTES, as /v1/send). Grants, the author check, the run fence and the operator refusal are
the engine's, on the server (choice p6).

Served only when all of these hold, else 404 ``projects_disabled`` with the reason:
- the relay runs on Postgres (``--pg-conninfo-file``): the project tables are the schema ``projects`` of the same
  database, under the same two roles. A SQLite relay never serves project memory;
- the engine package ``synthetics`` is importable;
- its files listed in PROJECTS_PIN hash as listed there (the engine commit this relay was tested with).
The owner migrates the schema and creates projects and grants with the engine's owner login (ruling D3); a relay copy
holds the relay_app login only.

An error answer is ``{"error": code, "message": text}``: the engine's codes, and from the relay itself
``projects_disabled`` (404), ``length_required`` (411), ``too_large`` (413), ``unsupported_media_type`` (415),
``bad_request`` (400) and ``project_store_unavailable`` (503, the database could not serve the call; the engine's
client retries it as ``project_unreachable``). No answer carries the connection string.
"""
from __future__ import annotations

import hashlib
import json
import os
import sys
import threading

PIN = os.path.join(os.path.dirname(os.path.abspath(__file__)), "PROJECTS_PIN")
JSON_TYPES = ("application/json",)


def is_project_path(path):
    return (path == "/v1/project" or path.startswith("/v1/project/") or path.startswith("/v1/runs/")
            or path == "/v1/company" or path.startswith("/v1/company/"))


def read_pin(path=PIN):
    """(commit, {relative file: sha256}) from PROJECTS_PIN."""
    commit, files = None, {}
    with open(path, encoding="utf-8") as fh:
        for raw in fh:
            line = raw.strip()
            if not line or line.startswith("#"):
                continue
            word, _, rest = line.partition(" ")
            if word == "commit" and len(rest.strip()) == 40:
                commit = rest.strip()
            elif word == "file" and len(rest.split()) == 2:
                name, digest = rest.split()
                files[name] = digest
            else:
                raise ValueError("PROJECTS_PIN: unknown line %r" % line[:60])
    if commit is None or not files:
        raise ValueError("PROJECTS_PIN needs a commit and at least one file")
    return commit, files


def _pinned_differences(root, files):
    """The relay's copy of the engine's companyjoin.pinned_differences (corp deploy CD4b, pin rule h1 condition 3):
    names in files whose file under root is missing, unreadable or does not hash (sha256 of the raw bytes) as listed;
    sorted. Used only when the installed engine has no companyjoin (older than CD4, so it can never match a pin that
    lists synthetics/companyjoin.py); tests/test_cd4b_pin.py checks the two give the same answers."""
    differ = []
    for name in sorted(files):
        try:
            with open(os.path.join(root, *str(name).split("/")), "rb") as fh:
                data = fh.read()
        except OSError:
            differ.append(name)
            continue
        if hashlib.sha256(data).hexdigest() != files[name]:
            differ.append(name)
    return differ


def pinned_differences_fn():
    """The one hash of pinned files: the installed engine's companyjoin.pinned_differences, the same function a
    laptop's `synthetics company join` uses against /v1/health's pin_files; the relay's copy when there is none."""
    try:
        from synthetics.companyjoin import pinned_differences
    except ImportError:
        return _pinned_differences
    return pinned_differences


def check_engine(root, files):
    """None when every pinned file under root (the directory holding the synthetics package) hashes as pinned;
    else the first difference by name, and how many more."""
    differ = pinned_differences_fn()(root, files)
    if not differ:
        return None
    more = " (and %d more)" % (len(differ) - 1) if len(differ) > 1 else ""
    return "%s is missing or differs from PROJECTS_PIN%s" % (differ[0], more)


def engine_version():
    """The installed engine's synthetics.__version__ for GET /v1/health (CD4b), or None when no engine is installed
    or it names no version string."""
    try:
        import synthetics
    except ImportError:
        return None
    version = getattr(synthetics, "__version__", None)
    return version if isinstance(version, str) else None


def load_engine(conninfo, pin=PIN):
    """(synthetics.projectservice, None) when this relay may serve project memory, else (None, reason)."""
    if not conninfo:
        return None, "project memory needs a relay on Postgres (--pg-conninfo-file)"
    try:
        from synthetics import projectservice
    except ImportError:
        return None, "the engine package (synthetics at the PROJECTS_PIN commit) is not installed"
    if projectservice.pg.psycopg is None:
        return None, "the Postgres driver psycopg is not installed (requirements-postgres.txt)"
    try:
        _commit, files = read_pin(pin)
    except (OSError, ValueError) as exc:
        return None, "PROJECTS_PIN is unreadable (%s)" % exc
    root = os.path.dirname(os.path.dirname(os.path.abspath(projectservice.__file__)))
    bad = check_engine(root, files)
    if bad:
        return None, "the installed engine does not match PROJECTS_PIN: " + bad
    return projectservice, None


class _Refused(Exception):
    def __init__(self, status, code, message):
        Exception.__init__(self, message)
        self.status, self.code, self.message = status, code, message


def _error(status, code, message, headers=None):
    return status, {"error": code, "message": message}, headers or []


def _body(environ, limit):
    try:
        length = int(environ.get("CONTENT_LENGTH") or "")
    except ValueError:
        raise _Refused(411, "length_required", "content length required")
    if length < 0:
        raise _Refused(400, "bad_request", "content length must not be negative")
    if length > limit:
        raise _Refused(413, "too_large", "body larger than %d bytes" % limit)
    ctype = (environ.get("CONTENT_TYPE") or "application/json").split(";")[0].strip().lower()
    if ctype not in JSON_TYPES:
        raise _Refused(415, "unsupported_media_type", "use application/json")
    try:
        body = json.loads(environ["wsgi.input"].read(length).decode("utf-8")) if length else {}
    except (UnicodeDecodeError, ValueError):
        raise _Refused(400, "bad_request", "body is not a JSON object")
    if not isinstance(body, dict):
        raise _Refused(400, "bad_request", "body is not a JSON object")
    return body


class Mount(object):
    """The project routes of one relay copy. Decides once, at the first project request, whether it serves."""

    def __init__(self, storage, pin=PIN):
        self._storage = storage
        self._pin = pin
        self._lock = threading.Lock()
        self._ready = False
        self.service = None
        self.reason = None
        self._conninfo = None

    def _decide(self):
        conninfo = getattr(self._storage, "conninfo", None)
        service, reason = load_engine(conninfo, self._pin)
        if service is not None:
            self._conninfo = conninfo
        return service, reason

    def ready(self):
        with self._lock:
            if not self._ready:
                self.service, self.reason = self._decide()
                self._ready = True
            return self.service is not None

    def schema_state(self):
        """(project schema version or None, reason code or None) for GET /v1/health (corp deploy CD2), after
        ready() said the routes are on. Opens one connection as the relay copy's own login and writes nothing
        (create=False); migrating=True only lets it read a schema that is behind instead of refusing it. A newer or
        changed migration is project_schema_mismatch, a missing one project_schema_behind, and so is no projects
        schema at all (the engine is installed but nobody ran `project migrate`). Other driver errors propagate (the
        caller answers store_unavailable)."""
        pg = self.service.pg
        try:
            be = pg.PostgresProjectBackend(self._conninfo, "t-health", "health", migrating=True)
        except pg.SchemaError:
            return None, "project_schema_mismatch"
        except pg.psycopg.errors.InvalidSchemaName:
            return None, "project_schema_behind"
        try:
            applied = be._applied()
        finally:
            be.close()
        version = max(applied) if applied else 0
        if any(v not in applied for v, _name, _stmts in pg.MIGRATIONS):
            return version, "project_schema_behind"
        return version, None

    def serve(self, scope, method, path, environ, query, limit):
        """(status, payload, headers) for one authenticated project request."""
        if not self.ready():
            return _error(404, "projects_disabled", self.reason)
        try:
            body = _body(environ, limit) if method == "POST" else None
        except _Refused as exc:
            return _error(exc.status, exc.code, exc.message)
        service = self.service
        unavailable = (service.pg.SchemaError,) + ((service.pg.psycopg.Error,) if service.pg.psycopg else ())
        try:
            status, payload = service.dispatch(self._conninfo, scope.token["tenant_id"], scope.token["label"],
                                               method, path, query, body)
        except unavailable as exc:
            # The class name only: a driver's message can name the host and the login.
            sys.stderr.write("relay: project store unavailable (%s)\n" % type(exc).__name__)
            return _error(503, "project_store_unavailable", "the project store could not serve this call",
                          [("Retry-After", "5")])
        return status, payload, []
