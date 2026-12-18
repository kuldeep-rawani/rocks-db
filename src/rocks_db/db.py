"""Thread-safe, RocksDB-inspired LSM key/value database."""

from __future__ import annotations

import os
import threading
from collections import deque
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Mapping

from .file_lock import DatabaseLock
from .manifest import Manifest
from .model import Entry
from .sst import SSTReader, write_sst
from .wal import DELETE, PUT, WAL


@dataclass(slots=True)
class _ImmutableMemtable:
    entries: dict[bytes, Entry]
    max_sequence: int


class Snapshot:
    """An in-process, immutable point-in-time view of the database."""

    def __init__(self, sequence_number: int, values: dict[bytes, bytes]) -> None:
        self.sequence_number = sequence_number
        self._values: Mapping[bytes, bytes] = MappingProxyType(values)

    def get(self, key: bytes) -> bytes | None:
        DB._validate_bytes("key", key)
        return self._values.get(key)

    def iterator(self) -> Iterator[tuple[bytes, bytes]]:
        return iter(sorted(self._values.items()))


class DB:
    """Persistent byte-key/value store using WAL, memtables, and SST files.

    One process should own a database directory at a time. Calls on a single
    handle are synchronized. Writes are WAL-synced before they are acknowledged.
    """

    _MAX_IMMUTABLE_MEMTABLES = 2
    _AUTO_COMPACTION_SST_COUNT = 4

    def __init__(self, path: str | os.PathLike[str], write_buffer_size: int = 4 * 1024 * 1024) -> None:
        if not isinstance(write_buffer_size, int) or write_buffer_size <= 0:
            raise ValueError("write_buffer_size must be a positive integer")
        self.path = Path(path)
        self.path.mkdir(parents=True, exist_ok=True)
        if not self.path.is_dir():
            raise NotADirectoryError(self.path)
        self._file_lock = DatabaseLock(self.path)

        self.write_buffer_size = write_buffer_size
        self._lock = threading.RLock()
        self._condition = threading.Condition(self._lock)
        self._active: dict[bytes, Entry] = {}
        self._active_bytes = 0
        self._immutables: deque[_ImmutableMemtable] = deque()
        self._last_sequence = 0
        self._last_flushed_sequence = 0
        self._closed = False
        self._closing = False
        self._failed = False
        self._background_error: BaseException | None = None
        self._stopping = False
        self._flush_running = False
        self._compaction_requested = False
        self._compaction_running = False

        self._sst_files: list[tuple[dict[str, object], SSTReader]] = []
        try:
            self._manifest = Manifest(self.path)
            payload = self._manifest.payload
            self._last_flushed_sequence = payload["last_flushed_sequence"]
            self._last_sequence = self._last_flushed_sequence
            for descriptor in payload["sst_files"]:
                reader = SSTReader(self.path / descriptor["name"])
                self._validate_sst_descriptor(descriptor, reader)
                if reader.max_sequence > self._last_flushed_sequence:
                    reader.close()
                    raise ValueError("SST sequence exceeds manifest checkpoint")
                self._sst_files.append((descriptor, reader))
            self._wal = WAL(self.path, self._apply_recovered, self._last_flushed_sequence)
        except BaseException:
            for _, reader in self._sst_files:
                reader.close()
            self._file_lock.close()
            raise

        self._worker = threading.Thread(
            target=self._background_worker,
            name=f"rocks-db-flush-{self.path.name}",
            daemon=True,
        )
        self._worker.start()

    def put(self, key: bytes, value: bytes) -> None:
        self._validate_bytes("key", key)
        self._validate_bytes("value", value)
        with self._condition:
            self._ensure_open()
            while len(self._immutables) >= self._MAX_IMMUTABLE_MEMTABLES:
                self._condition.wait()
                self._ensure_open()
            sequence = self._last_sequence + 1
            try:
                self._wal.append(PUT, sequence, key, value)
            except OSError:
                self._failed = True
                raise
            self._publish_active(key, Entry(sequence, value))

    def get(self, key: bytes) -> bytes | None:
        self._validate_bytes("key", key)
        with self._lock:
            self._ensure_open()
            entry = self._find_entry_locked(key)
            return None if entry is None else entry.value

    def delete(self, key: bytes) -> None:
        self._validate_bytes("key", key)
        with self._condition:
            self._ensure_open()
            while len(self._immutables) >= self._MAX_IMMUTABLE_MEMTABLES:
                self._condition.wait()
                self._ensure_open()
            sequence = self._last_sequence + 1
            try:
                self._wal.append(DELETE, sequence, key, b"")
            except OSError:
                self._failed = True
                raise
            self._publish_active(key, Entry(sequence, None))

    def iterator(self) -> Iterator[tuple[bytes, bytes]]:
        """Return an ordered iterator over a stable copy of the current view."""
        return self.snapshot().iterator()

    def snapshot(self) -> Snapshot:
        """Capture a stable point-in-time view at the current sequence number."""
        with self._lock:
            self._ensure_open()
            visible: dict[bytes, Entry] = {}
            for _, reader in self._sst_files:
                for key, entry in reader.entries():
                    self._keep_newest(visible, key, entry)
            for immutable in self._immutables:
                for key, entry in immutable.entries.items():
                    self._keep_newest(visible, key, entry)
            for key, entry in self._active.items():
                self._keep_newest(visible, key, entry)
            values = {
                key: entry.value
                for key, entry in visible.items()
                if entry.value is not None
            }
            return Snapshot(self._last_sequence, values)

    def flush(self) -> None:
        """Freeze and persist all currently buffered writes as an SST."""
        with self._condition:
            self._ensure_open()
            self._freeze_active_locked()
            while self._immutables or self._flush_running:
                self._raise_background_error_locked()
                self._condition.wait()
            self._raise_background_error_locked()

    def compact(self) -> None:
        """Merge all installed SST files into one sorted table."""
        self.flush()
        with self._condition:
            self._ensure_open()
            self._compaction_requested = True
            self._condition.notify_all()
            while self._compaction_requested or self._compaction_running:
                self._raise_background_error_locked()
                self._condition.wait()
            self._raise_background_error_locked()

    def close(self) -> None:
        flush_error: BaseException | None = None
        with self._condition:
            if self._closed:
                return
            if self._closing:
                while not self._closed:
                    self._condition.wait()
                return
            self._closing = True
            if not self._failed and self._background_error is None:
                self._freeze_active_locked()
                while self._immutables or self._flush_running:
                    if self._background_error is not None:
                        flush_error = RuntimeError(
                            "background storage worker failed while closing"
                        )
                        flush_error.__cause__ = self._background_error
                        break
                    self._condition.wait()
            self._stopping = True
            self._condition.notify_all()
        self._worker.join()

        with self._lock:
            self._closed = True
            try:
                self._wal.close()
            finally:
                for _, reader in self._sst_files:
                    reader.close()
                self._file_lock.close()
            self._condition.notify_all()
        if flush_error is not None:
            raise flush_error

    def __enter__(self) -> DB:
        with self._lock:
            self._ensure_open()
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.close()

    @staticmethod
    def _validate_bytes(name: str, value: object) -> None:
        if not isinstance(value, bytes):
            raise TypeError(f"{name} must be bytes, got {type(value).__name__}")

    def _ensure_open(self) -> None:
        if self._closed or self._closing:
            raise RuntimeError("database is closed or closing")
        if self._failed:
            raise RuntimeError("database is unusable after a WAL write failure; reopen it")
        self._raise_background_error_locked()

    def _raise_background_error_locked(self) -> None:
        if self._background_error is not None:
            raise RuntimeError("background storage worker failed; reopen the database") from self._background_error

    def _apply_recovered(self, operation: int, sequence: int, key: bytes, value: bytes) -> None:
        entry = Entry(sequence, value if operation == PUT else None)
        self._active[key] = entry
        self._active_bytes += self._entry_size(key, entry)
        self._last_sequence = sequence

    def _publish_active(self, key: bytes, entry: Entry) -> None:
        try:
            previous = self._active.get(key)
            if previous is not None:
                self._active_bytes -= self._entry_size(key, previous)
            self._active[key] = entry
            self._active_bytes += self._entry_size(key, entry)
            self._last_sequence = entry.sequence_number
            if self._active_bytes >= self.write_buffer_size:
                self._freeze_active_locked()
        except BaseException:
            self._failed = True
            raise

    @staticmethod
    def _entry_size(key: bytes, entry: Entry) -> int:
        return len(key) + (len(entry.value) if entry.value is not None else 0) + 48

    def _freeze_active_locked(self) -> None:
        if not self._active:
            return
        max_sequence = max(entry.sequence_number for entry in self._active.values())
        self._immutables.append(_ImmutableMemtable(self._active, max_sequence))
        self._active = {}
        self._active_bytes = 0
        self._condition.notify_all()

    def _find_entry_locked(self, key: bytes) -> Entry | None:
        entry = self._active.get(key)
        if entry is not None:
            return entry
        for immutable in reversed(self._immutables):
            entry = immutable.entries.get(key)
            if entry is not None:
                return entry
        best: Entry | None = None
        for _, reader in reversed(self._sst_files):
            entry = reader.lookup(key)
            if entry is not None and (best is None or entry.sequence_number > best.sequence_number):
                best = entry
        return best

    @staticmethod
    def _keep_newest(entries: dict[bytes, Entry], key: bytes, entry: Entry) -> None:
        current = entries.get(key)
        if current is None or entry.sequence_number > current.sequence_number:
            entries[key] = entry

    def _background_worker(self) -> None:
        while True:
            with self._condition:
                while (
                    not self._immutables
                    and not self._compaction_requested
                    and not self._stopping
                    and self._background_error is None
                ):
                    self._condition.wait()
                if self._background_error is not None:
                    if self._stopping:
                        return
                    self._condition.wait()
                    continue
                if self._immutables:
                    immutable = self._immutables[0]
                    self._flush_running = True
                    job = "flush"
                elif self._compaction_requested:
                    self._compaction_requested = False
                    self._compaction_running = True
                    job = "compact"
                elif self._stopping:
                    return
                else:
                    continue
            try:
                if job == "flush":
                    self._flush_immutable(immutable)
                else:
                    self._run_compaction()
            except BaseException as exc:
                with self._condition:
                    self._background_error = exc
            finally:
                with self._condition:
                    if job == "flush":
                        self._flush_running = False
                    else:
                        self._compaction_running = False
                    self._condition.notify_all()

    def _flush_immutable(self, immutable: _ImmutableMemtable) -> None:
        descriptor = write_sst(self.path, immutable.entries.items())
        reader = SSTReader(self.path / descriptor["name"])
        try:
            with self._condition:
                if not self._immutables or self._immutables[0] is not immutable:
                    raise RuntimeError("immutable memtable queue changed during flush")
                new_payload = dict(self._manifest.payload)
                new_payload["sst_files"] = list(self._manifest.payload["sst_files"]) + [descriptor]
                new_payload["last_flushed_sequence"] = immutable.max_sequence
                self._manifest.commit(new_payload)
                self._sst_files.append((descriptor, reader))
                reader = None  # ownership transferred to the database
                self._last_flushed_sequence = immutable.max_sequence
                self._immutables.popleft()
                # Manifest first, WAL checkpoint second: either old WAL or the
                # compacted WAL can recover the same committed state.
                self._wal.rewrite_after(self._last_flushed_sequence)
                if len(self._sst_files) >= self._AUTO_COMPACTION_SST_COUNT:
                    self._compaction_requested = True
                self._condition.notify_all()
        finally:
            if reader is not None:
                reader.close()

    def _run_compaction(self) -> None:
        with self._lock:
            inputs = list(self._sst_files)
        if len(inputs) < 2:
            return

        merged: dict[bytes, Entry] = {}
        for _, reader in inputs:
            for key, entry in reader.entries():
                self._keep_newest(merged, key, entry)
        # Every installed SST is an input. Therefore a tombstone in this set
        # cannot be hiding a value in a non-input older table.
        output_entries = [
            (key, entry) for key, entry in merged.items() if entry.value is not None
        ]
        descriptor = write_sst(self.path, output_entries) if output_entries else None
        new_reader = SSTReader(self.path / descriptor["name"]) if descriptor else None
        try:
            with self._condition:
                old_files = list(self._sst_files)
                new_files = [(descriptor, new_reader)] if descriptor and new_reader else []
                new_payload = dict(self._manifest.payload)
                new_payload["sst_files"] = [item[0] for item in new_files]
                self._manifest.commit(new_payload)
                self._sst_files = new_files
                new_reader = None
                for _, reader in old_files:
                    reader.close()
                for old_descriptor, _ in old_files:
                    try:
                        (self.path / old_descriptor["name"]).unlink()
                    except FileNotFoundError:
                        pass
                self._sync_database_directory()
                self._condition.notify_all()
        finally:
            if new_reader is not None:
                new_reader.close()

    def _sync_database_directory(self) -> None:
        flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
        fd = os.open(self.path, flags)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    @staticmethod
    def _validate_sst_descriptor(descriptor: dict[str, object], reader: SSTReader) -> None:
        try:
            smallest = bytes.fromhex(str(descriptor["smallest_key"]))
            largest = bytes.fromhex(str(descriptor["largest_key"]))
            max_sequence = int(descriptor["max_sequence"])
            entry_count = int(descriptor["entry_count"])
        except (KeyError, ValueError, TypeError) as exc:
            reader.close()
            raise ValueError("invalid SST metadata in manifest") from exc
        if (
            smallest != reader.smallest_key
            or largest != reader.largest_key
            or max_sequence != reader.max_sequence
            or entry_count != reader.entry_count
        ):
            reader.close()
            raise ValueError(f"SST metadata mismatch for {reader.path.name}")
