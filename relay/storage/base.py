"""The storage interface (P0 r1 §1). The app, the auth path and the operator CLI call only these methods, so a
company that wants another database writes one class with them and runs the two-tenant cases of
tests/test_storage_contract.py (TwoTenantsCases) and the session of tests/test_storage_postgres.py (SameOnBothTest)
against it.

Both backends (SQLite S1, Postgres S2) follow the S3 rules: leased pickup (a returned envelope is not handed out
again until its lease ends), the body kept on ack, reject and expiry, expiry once after 7 days, purge only by the
operator past the tenant's retention, the rate limit and the clock check in the database. States in the database:
stored, leased, delivered, rejected, expired (core.wire_state gives /v1/status the v1 names). The rules that are not
SQL (envelope schema, ack shape, correlation) live in relay/core.py and are shared by every backend.
"""
from __future__ import annotations


class SchemaError(RuntimeError):
    """The database's recorded migrations do not match this code (behind, newer or changed), or this login may not
    change the schema."""


class LegacyLayout(ValueError):
    """The data directory holds the pre-r1 layout (control.sqlite3, tenants/<id>.sqlite3) and no relay.sqlite3."""


class Storage(object):
    """One relay database. Thread-safe: every thread uses its own connection."""

    backend = None

    # ---- setup ------------------------------------------------------------------------------------
    def migrate(self, target=None):
        """Apply the versioned migrations not yet applied, up to target; return the versions applied."""
        raise NotImplementedError

    def schema_version(self):
        raise NotImplementedError

    def ensure_partitions(self, now):
        """Create the storage's time partitions for now's month and the next ones; return the names created.
        Postgres: month partitions of messages (S2). SQLite: none, so nothing to do."""
        raise NotImplementedError

    def close(self):
        """Close this thread's connection."""
        raise NotImplementedError

    def check_clock(self, local_now):
        """Seconds local_now is ahead of the database's clock (negative: behind)."""
        raise NotImplementedError

    def rate_take(self, token_id, now, rate, burst):
        """One request from token_id: 0 when allowed, else the whole seconds to wait. Shared by every copy."""
        raise NotImplementedError

    def set_retention(self, tenant_id, days):
        """Days (1-36500) a done message is kept before the operator's purge, or None to keep it."""
        raise NotImplementedError

    # ---- tenants and tokens (operator CLI + auth path) ---------------------------------------------
    def add_tenant(self, name):
        raise NotImplementedError

    def disable_tenant(self, tenant_id):
        raise NotImplementedError

    def delete_tenant(self, tenant_id):
        raise NotImplementedError

    def tenants(self):
        raise NotImplementedError

    def issue_token(self, tenant_id, kind, label, host=None):
        raise NotImplementedError

    def revoke_token(self, token):
        raise NotImplementedError

    def revoke_token_id(self, tenant_id, token_id):
        """Revoke by token id (CD4b: a batch rollback's leftovers); True when a live token was revoked."""
        raise NotImplementedError

    def tokens(self, tenant_id):
        raise NotImplementedError

    def lookup(self, token):
        """Active token -> {token_id, tenant_id, kind, label, host}; None when unknown, revoked or tenant disabled."""
        raise NotImplementedError

    def touch(self, token_id, at):
        raise NotImplementedError

    # ---- migrate-legacy (P0 r1 §8, S6; operator only) -------------------------------------------------
    def import_tenant(self, bundle, resume=False):
        """Copy one legacy tenant (relay/legacy.py read(): tenant, tokens, routes, envelopes, questions, counters) in
        one transaction, keeping ids, token hashes (issued tokens keep working), times and states. A tenant already
        present is refused (ValueError) unless resume, which inserts only the rows still missing."""
        raise NotImplementedError

    def table_counts(self, tenant_id):
        """{tokens, routes, envelopes, questions, counters}: this tenant's row counts (migrate-legacy compares them)."""
        raise NotImplementedError

    # ---- routes (fail closed: no route, no delivery) ------------------------------------------------
    def add_route(self, tenant_id, sender, recipient, both=False):
        raise NotImplementedError

    def remove_route(self, tenant_id, sender, recipient):
        raise NotImplementedError

    def routes(self, tenant_id):
        raise NotImplementedError

    # ---- per request -------------------------------------------------------------------------------
    def tenant(self, tenant_id):
        """A TenantView for one tenant: ValueError for a malformed id, LookupError for an unknown one. The tenant
        comes from the bearer token (tenancy.scope_for), never from the request."""
        raise NotImplementedError


class TenantView(object):
    """One tenant's mail. Every method reads and writes that tenant's rows only."""

    tenant_id = None

    def pennant(self):
        raise NotImplementedError

    def send(self, lines, label, now, mailbox_cap):
        raise NotImplementedError

    def inbox(self, label, limit, after_seq, now, lease_s=60, holder=""):
        raise NotImplementedError

    def ack(self, items, label, now):
        raise NotImplementedError

    def status(self, ids, label):
        raise NotImplementedError

    def sweep(self, now, purge=False):
        """Expire; with purge (operator only) also delete done rows past the tenant's retention."""
        raise NotImplementedError

    def export_metadata(self):
        raise NotImplementedError

    def counter(self, employee, name):
        raise NotImplementedError

    def close(self):
        raise NotImplementedError
