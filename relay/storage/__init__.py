"""Relay storage backends (P0 r1 §1): the single-file SQLite backend (open_storage, used by serve and the CLI) and
the Postgres backend (relay/storage/postgres.py, S2; serve and the CLI open it with --pg-conninfo-file, S3)."""
from __future__ import annotations

from .base import LegacyLayout, SchemaError, Storage, TenantView


def open_storage(data_dir):
    """The relay's storage for a data directory: data_dir/relay.sqlite3 (created, migrated, mode 0600)."""
    from .sqlite import SqliteStorage
    return SqliteStorage(data_dir)


__all__ = ["LegacyLayout", "SchemaError", "Storage", "TenantView", "open_storage"]
