"""A small educational storage engine inspired by RocksDB."""

from .db import DB, Snapshot

__all__ = ["DB", "Snapshot"]
