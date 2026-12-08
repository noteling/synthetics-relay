"""Relay storage backends (P0 r1 §1). S1: the single-file SQLite backend; S2 adds Postgres."""
from __future__ import annotations

from .base import LegacyLayout, SchemaError, Storage, TenantView


def open_storage(data_dir):
    """The relay's storage for a data directory: data_dir/relay.sqlite3 (created, migrated, mode 0600)."""
    from .sqlite import SqliteStorage
    return SqliteStorage(data_dir)


__all__ = ["LegacyLayout", "SchemaError", "Storage", "TenantView", "open_storage"]
