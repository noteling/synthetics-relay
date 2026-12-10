"""Read the pre-r1 layout (P0 r1 §8, S6): DIR/control.sqlite3 (tenants, tokens) and one DIR/tenants/<id>.sqlite3 per
tenant (routes, envelopes, questions, counters), as relay main 7aef028 wrote them.

Only `relay migrate-legacy` uses this; the new code never reads the old layout anywhere else. The legacy files are
never written: each is opened read-only and `immutable`, so SQLite takes no lock and creates no -wal or -shm file in
DIR. A -wal file with frames in it means the legacy relay is still running or stopped uncleanly, and immutable would
miss those frames, so the reader refuses it: stop the old relay (a clean stop checkpoints its WAL) first.
"""
from __future__ import annotations

import os
import sqlite3
from urllib.parse import quote

from .tenancy import TENANT_ID_RE

CONTROL = "control.sqlite3"
TENANTS = "tenants"
# Legacy -> r1 envelope states (the same map as SQLite migration 2).
STATES = {"stored": "stored", "fetched": "leased", "acked": "delivered", "rejected": "rejected", "expired": "expired"}
TENANT_COLUMNS = ("id", "name", "created_at", "disabled_at")
TOKEN_COLUMNS = ("id", "tenant_id", "kind", "source_label", "host", "sha256", "created_at", "revoked_at",
                 "last_used_at")
ROUTE_COLUMNS = ("sender", "recipient", "created_at")
ENVELOPE_COLUMNS = ("id", "sender", "recipient", "kind", "payload_sha256", "meta", "body", "answers", "correlated",
                    "answers_envelope", "state", "created_at", "fetched_at", "done_at", "event_id", "error",
                    "late_reply")
QUESTION_COLUMNS = ("envelope_id", "asker", "recipient", "question_id", "state", "created_at")
COUNTER_COLUMNS = ("employee", "name", "n")
TABLES = ("tokens", "routes", "envelopes", "questions", "counters")


class LegacyError(ValueError):
    """The directory is not a readable pre-r1 layout."""


def _open(path):
    if not os.path.isfile(path) or os.path.islink(path):
        raise LegacyError("%s is missing or not a regular file" % path)
    wal = path + "-wal"
    if os.path.exists(wal) and os.path.getsize(wal) > 0:
        raise LegacyError("%s has unflushed changes in %s: stop the legacy relay cleanly first" % (path, wal))
    conn = sqlite3.connect("file:%s?mode=ro&immutable=1" % quote(os.path.abspath(path)), uri=True)
    conn.execute("PRAGMA query_only=ON")
    return conn


def _rows(conn, table, columns, order):
    sql = "SELECT %s FROM %s ORDER BY %s" % (", ".join(columns), table, order)
    return [dict(zip(columns, row)) for row in conn.execute(sql)]


def read(data_dir, only=None):
    """[bundle] for every tenant in DIR (or the one tenant id `only`), oldest first. A bundle is
    {tenant, tokens, routes, envelopes (legacy seq order, r1 states), questions, counters}."""
    control = _open(os.path.join(data_dir, CONTROL))
    try:
        tenants = _rows(control, "tenants", TENANT_COLUMNS, "created_at, id")
        tokens = _rows(control, "tokens", TOKEN_COLUMNS, "created_at, id")
    finally:
        control.close()
    if only is not None:
        tenants = [t for t in tenants if t["id"] == only]
        if not tenants:
            raise LegacyError("no tenant %s in %s" % (only, data_dir))
    bundles = []
    for tenant in tenants:
        if not TENANT_ID_RE.fullmatch(tenant["id"] or ""):
            raise LegacyError("tenant id %r is malformed" % tenant["id"])
        bundle = {"tenant": tenant, "tokens": [t for t in tokens if t["tenant_id"] == tenant["id"]],
                  "routes": [], "envelopes": [], "questions": [], "counters": []}
        path = os.path.join(data_dir, TENANTS, tenant["id"] + ".sqlite3")
        if os.path.exists(path):          # a tenant that never had a route or a message has no file
            conn = _open(path)
            try:
                bundle["routes"] = _rows(conn, "routes", ROUTE_COLUMNS, "sender, recipient")
                bundle["envelopes"] = _rows(conn, "envelopes", ENVELOPE_COLUMNS, "seq")
                bundle["questions"] = _rows(conn, "questions", QUESTION_COLUMNS, "envelope_id")
                bundle["counters"] = _rows(conn, "counters", COUNTER_COLUMNS, "employee, name")
            finally:
                conn.close()
        for env in bundle["envelopes"]:
            if env["state"] not in STATES:
                raise LegacyError("envelope %s has unknown state %r" % (env["id"], env["state"]))
            env["state"] = STATES[env["state"]]
            if env["state"] in ("stored", "leased"):
                # e11 (S3): done_at is written only with a terminal state, which the purge relies on.
                env["done_at"] = None
        bundles.append(bundle)
    return bundles


def counts(bundle):
    return {table: len(bundle[table]) for table in TABLES}
