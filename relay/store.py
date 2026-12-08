"""Compatibility names (P0 r1 S1). The envelope, ack and correlation rules moved to relay/core.py and the storage to
relay/storage/; these names keep the operator CLI, the client and the tests importing from one place.

- Control: the relay's storage for a data directory (relay/storage/sqlite.py SqliteStorage).
- TenantStore(data_dir_or_storage, tenant_id): one tenant's view; given a data directory it opens and owns its
  storage, and close() closes it.
"""
from __future__ import annotations

from .core import (ACK_FIELDS, EVENT_RE, EXPIRE_AFTER, EXPORT_ENVELOPE_COLUMNS, EXPORT_QUESTION_COLUMNS, HOP_FIELDS,
                   HOPS, KEEP_AFTER, KINDS, LEVELS, MAILBOX_CAP, MAX_BODY, MAX_TEXT, MESSAGE_RE, OPTIONAL,
                   QUESTION_RE, REQUIRED, TS_RE, ERROR_RE, Reject, canonical, correlate, valid_ack, valid_hop,
                   validate_envelope)
from .storage.sqlite import SqliteStorage as Control
from .storage.sqlite import SqliteTenant as TenantStore

__all__ = ["ACK_FIELDS", "EVENT_RE", "EXPIRE_AFTER", "EXPORT_ENVELOPE_COLUMNS", "EXPORT_QUESTION_COLUMNS",
           "HOP_FIELDS", "HOPS", "KEEP_AFTER", "KINDS", "LEVELS", "MAILBOX_CAP", "MAX_BODY", "MAX_TEXT",
           "MESSAGE_RE", "OPTIONAL", "QUESTION_RE", "REQUIRED", "TS_RE", "ERROR_RE", "Reject", "canonical",
           "correlate", "valid_ack", "valid_hop", "validate_envelope", "Control", "TenantStore"]
