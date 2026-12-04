"""Tenancy vendored from synthetics-telemetry (Codex ruling Q2: same code, separate deployments and control files).

Copied from telemetry/store.py (Control: tenants and tokens), telemetry/auth.py (bearer path) and
telemetry/contract.py (format_ts/parse_ts) at the commit in TELEMETRY_PIN. Differences, all listed in TELEMETRY_PIN and checked by tests/test_parity.py:
- one token kind, `relay`, issued per (employee, host): the label is the employee ID and a `host` column names the
  computer, so one host's token can be revoked alone;
- no viewers, sessions or cookies (the relay has no HTML; visibility belongs to telemetry);
- token prefix `rly_` instead of `tlm_`;
- `delete_tenant` without the viewer and session deletes (R2).
The tenant comes only from the bearer token, never from the URL, query or body.
"""
from __future__ import annotations

import hashlib
import os
import re
import secrets
import sqlite3
import threading
from datetime import datetime, timezone

TENANT_ID_RE = re.compile(r"^t_[0-9a-f]{16}$")
EMPLOYEE_RE = re.compile(r"^employee-[0-9a-f]{32}$")
HOST_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
# Always .fullmatch: re.match with `$` accepts one trailing "\n" (relay #8). The patterns keep telemetry's text.
TOKEN_KINDS = ("relay",)

CONTROL_SCHEMA = """
CREATE TABLE IF NOT EXISTS tenants (
  id TEXT PRIMARY KEY, name TEXT NOT NULL, created_at TEXT NOT NULL, disabled_at TEXT);
CREATE TABLE IF NOT EXISTS tokens (
  id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL REFERENCES tenants(id), kind TEXT NOT NULL,
  source_label TEXT NOT NULL, host TEXT NOT NULL, sha256 TEXT NOT NULL UNIQUE, created_at TEXT NOT NULL,
  revoked_at TEXT, last_used_at TEXT);
"""


def format_ts(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def parse_ts(text):
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)


def _now():
    return datetime.now(timezone.utc)


def _connect(path):
    conn = sqlite3.connect(path, isolation_level=None, check_same_thread=False, timeout=30)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def token_sha(token):
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


class Control(object):
    """Tenants and tokens. Only the auth path and the operator CLI use this."""

    def __init__(self, data_dir):
        self.data_dir = data_dir
        os.makedirs(os.path.join(data_dir, "tenants"), exist_ok=True)
        self.path = os.path.join(data_dir, "control.sqlite3")
        self._local = threading.local()
        self.conn.executescript(CONTROL_SCHEMA)

    @property
    def conn(self):
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = _connect(self.path)
            self._local.conn = conn
        return conn

    def close(self):
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            conn.close()
            self._local.conn = None

    def add_tenant(self, name):
        from .store import TenantStore
        tenant_id = "t_" + secrets.token_hex(8)
        self.conn.execute("INSERT INTO tenants (id, name, created_at) VALUES (?, ?, ?)",
                          (tenant_id, name, format_ts(_now())))
        TenantStore(self.data_dir, tenant_id, create=True).close()
        return tenant_id

    def disable_tenant(self, tenant_id):
        self.conn.execute("UPDATE tenants SET disabled_at = ? WHERE id = ? AND disabled_at IS NULL",
                          (format_ts(_now()), tenant_id))

    def issue_token(self, tenant_id, kind, label, host=None):
        if kind not in TOKEN_KINDS:
            raise ValueError("token kind must be one of %s" % ", ".join(TOKEN_KINDS))
        if not EMPLOYEE_RE.fullmatch(label or ""):
            raise ValueError("label must be an employee ID (employee-<32 hex>)")
        if not HOST_RE.fullmatch(host or ""):
            raise ValueError("--host: letters, digits and . _ -, at most 64")
        if not self.conn.execute("SELECT 1 FROM tenants WHERE id = ?", (tenant_id,)).fetchone():
            raise ValueError("no such tenant")
        token = "rly_%s_%s" % (kind, secrets.token_urlsafe(32))
        self.conn.execute(
            "INSERT INTO tokens (id, tenant_id, kind, source_label, host, sha256, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            ("k_" + secrets.token_hex(8), tenant_id, kind, label, host, token_sha(token), format_ts(_now())))
        return token

    def delete_tenant(self, tenant_id):
        """Remove a tenant: its control rows (tokens) and its file (routes, envelopes, questions). Irreversible.
        Telemetry's version, without its viewers and sessions (the relay has none)."""
        if not TENANT_ID_RE.fullmatch(tenant_id or ""):
            raise ValueError("bad tenant id")
        conn = self.conn
        conn.execute("BEGIN IMMEDIATE")
        try:
            if not conn.execute("SELECT 1 FROM tenants WHERE id = ?", (tenant_id,)).fetchone():
                raise ValueError("no such tenant")
            conn.execute("DELETE FROM tokens WHERE tenant_id = ?", (tenant_id,))
            conn.execute("DELETE FROM tenants WHERE id = ?", (tenant_id,))
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        base = os.path.join(self.data_dir, "tenants", tenant_id + ".sqlite3")
        for path in (base, base + "-wal", base + "-shm"):
            try:
                os.remove(path)
            except FileNotFoundError:
                pass

    def revoke_token(self, token):
        self.conn.execute("UPDATE tokens SET revoked_at = ? WHERE sha256 = ? AND revoked_at IS NULL",
                          (format_ts(_now()), token_sha(token)))

    def lookup(self, token):
        """Active token -> {token_id, tenant_id, kind, label, host}; None when unknown, revoked or tenant disabled."""
        row = self.conn.execute(
            "SELECT k.id, k.tenant_id, k.kind, k.source_label, k.host FROM tokens k JOIN tenants t ON t.id = k.tenant_id "
            "WHERE k.sha256 = ? AND k.revoked_at IS NULL AND t.disabled_at IS NULL",
            (token_sha(token),)).fetchone()
        if row is None:
            return None
        return {"token_id": row[0], "tenant_id": row[1], "kind": row[2], "label": row[3], "host": row[4]}

    def touch(self, token_id, at):
        self.conn.execute("UPDATE tokens SET last_used_at = ? WHERE id = ?", (format_ts(at), token_id))

    def tenants(self):
        return [{"id": r[0], "name": r[1], "created_at": r[2], "disabled_at": r[3]} for r in self.conn.execute(
            "SELECT id, name, created_at, disabled_at FROM tenants ORDER BY created_at, id")]

    def tokens(self, tenant_id):
        """Token rows without secrets (only ids, labels, hosts and times)."""
        return [{"id": r[0], "label": r[1], "host": r[2], "created_at": r[3], "revoked_at": r[4],
                 "last_used_at": r[5]} for r in self.conn.execute(
            "SELECT id, source_label, host, created_at, revoked_at, last_used_at FROM tokens WHERE tenant_id = ? "
            "ORDER BY created_at, id", (tenant_id,))]


# ---- auth (telemetry/auth.py bearer path) ----------------------------------------------------
class AuthError(Exception):
    def __init__(self, status, message):
        Exception.__init__(self, message)
        self.status = status


class TenantScope(object):
    """Holds the only connection to one tenant's file for one request."""

    def __init__(self, store, token):
        self.store = store
        self.token = token

    @property
    def tenant_id(self):
        return self.store.tenant_id

    def close(self):
        self.store.close()


def bearer_token(environ):
    header = environ.get("HTTP_AUTHORIZATION", "")
    if not header.startswith("Bearer "):
        return None
    token = header[len("Bearer "):].strip()
    return token or None


def scope_for(environ, control, data_dir, need, now=None):
    """need: 'relay'. 401 = no valid credential, 403 = valid credential of the wrong type."""
    from .store import TenantStore
    token = bearer_token(environ)
    if token is None:
        raise AuthError(401, "missing bearer token")
    info = control.lookup(token)
    if info is None:
        raise AuthError(401, "invalid or revoked token")
    if info["kind"] != need:
        raise AuthError(403, "token type not allowed here")
    try:
        store = TenantStore(data_dir, info["tenant_id"])
    except (LookupError, ValueError):
        raise AuthError(401, "invalid or revoked token")
    return TenantScope(store, info)
