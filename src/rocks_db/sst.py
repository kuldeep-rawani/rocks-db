"""Immutable sorted SST files with checksums and sparse point indexes."""

from __future__ import annotations

import bisect
import os
import secrets
import struct
import zlib
from collections.abc import Iterable
from pathlib import Path

from .model import Entry

MAGIC = b"RDBSST01"
_LENGTH = struct.Struct(">I")
_FIELDS = struct.Struct(">BQII")
_CRC = struct.Struct(">I")
_PUT = 1
_DELETE = 2
_MAX_U32 = (1 << 32) - 1
_SPARSE_INTERVAL = 32


def write_sst(directory: Path, entries: Iterable[tuple[bytes, Entry]]) -> dict[str, object]:
    ordered = sorted(entries, key=lambda pair: pair[0])
    if not ordered:
        raise ValueError("cannot write an empty SST")
    name = f"sst-{secrets.token_hex(12)}.sst"
    temp_path = directory / f"{name}.tmp"
    final_path = directory / name
    previous_key: bytes | None = None
    max_sequence = 0
    try:
        with temp_path.open("wb") as sst_file:
            sst_file.write(MAGIC)
            for key, entry in ordered:
                if previous_key is not None and key <= previous_key:
                    raise ValueError("SST keys must be unique and sorted")
                operation = _PUT if entry.value is not None else _DELETE
                value = entry.value or b""
                body = _FIELDS.pack(operation, entry.sequence_number, len(key), len(value))
                body += key + value
                length = _LENGTH.pack(len(body))
                crc = _CRC.pack(zlib.crc32(length + body) & _MAX_U32)
                frame = length + body + crc
                sst_file.write(frame)
                previous_key = key
                max_sequence = max(max_sequence, entry.sequence_number)
            sst_file.flush()
            os.fsync(sst_file.fileno())
        os.replace(temp_path, final_path)
        _sync_directory(directory)
    except BaseException:
        try:
            temp_path.unlink()
        except FileNotFoundError:
            pass
        raise

    return {
        "name": name,
        "smallest_key": ordered[0][0].hex(),
        "largest_key": ordered[-1][0].hex(),
        "max_sequence": max_sequence,
        "entry_count": len(ordered),
    }


class SSTReader:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._fd = os.open(path, os.O_RDONLY)
        self._index: list[tuple[bytes, int]] = []
        self._index_keys: list[bytes] = []
        self.entry_count = 0
        self.smallest_key = b""
        self.largest_key = b""
        self.max_sequence = 0
        try:
            self._load_index()
        except BaseException:
            os.close(self._fd)
            raise

    def lookup(self, key: bytes) -> Entry | None:
        if not self._index or key < self.smallest_key or key > self.largest_key:
            return None
        index = max(0, bisect.bisect_right(self._index_keys, key) - 1)
        offset = self._index[index][1]
        file_size = os.fstat(self._fd).st_size
        while offset < file_size:
            record, next_offset = self._read_record(offset)
            record_key, entry = record
            if record_key == key:
                return entry
            if record_key > key:
                return None
            offset = next_offset
        return None

    def entries(self) -> list[tuple[bytes, Entry]]:
        result: list[tuple[bytes, Entry]] = []
        offset = len(MAGIC)
        file_size = os.fstat(self._fd).st_size
        while offset < file_size:
            record, offset = self._read_record(offset)
            result.append(record)
        return result

    def close(self) -> None:
        os.close(self._fd)

    def _load_index(self) -> None:
        file_size = os.fstat(self._fd).st_size
        if file_size < len(MAGIC) or os.pread(self._fd, len(MAGIC), 0) != MAGIC:
            raise ValueError(f"invalid SST header in {self.path}")
        offset = len(MAGIC)
        previous_key: bytes | None = None
        while offset < file_size:
            (record, next_offset) = self._read_record(offset)
            key, entry = record
            if previous_key is not None and key <= previous_key:
                raise ValueError(f"SST keys are not strictly sorted in {self.path}")
            if self.entry_count % _SPARSE_INTERVAL == 0:
                self._index.append((key, offset))
                self._index_keys.append(key)
            if self.entry_count == 0:
                self.smallest_key = key
            self.largest_key = key
            self.max_sequence = max(self.max_sequence, entry.sequence_number)
            self.entry_count += 1
            previous_key = key
            offset = next_offset
        if self.entry_count == 0:
            raise ValueError(f"empty SST file {self.path}")

    def _read_record(self, offset: int) -> tuple[tuple[bytes, Entry], int]:
        length_bytes = os.pread(self._fd, _LENGTH.size, offset)
        if len(length_bytes) != _LENGTH.size:
            raise ValueError(f"truncated SST length at byte {offset} in {self.path}")
        (body_length,) = _LENGTH.unpack(length_bytes)
        if body_length < _FIELDS.size:
            raise ValueError(f"invalid SST record length at byte {offset} in {self.path}")
        body = os.pread(self._fd, body_length, offset + _LENGTH.size)
        crc_bytes = os.pread(self._fd, _CRC.size, offset + _LENGTH.size + body_length)
        if len(body) != body_length or len(crc_bytes) != _CRC.size:
            raise ValueError(f"truncated SST record at byte {offset} in {self.path}")
        (expected_crc,) = _CRC.unpack(crc_bytes)
        if expected_crc != (zlib.crc32(length_bytes + body) & _MAX_U32):
            raise ValueError(f"SST checksum mismatch at byte {offset} in {self.path}")
        operation, sequence, key_length, value_length = _FIELDS.unpack_from(body)
        if _FIELDS.size + key_length + value_length != body_length:
            raise ValueError(f"invalid SST key/value lengths at byte {offset} in {self.path}")
        if operation not in (_PUT, _DELETE) or sequence == 0:
            raise ValueError(f"invalid SST record at byte {offset} in {self.path}")
        if operation == _DELETE and value_length != 0:
            raise ValueError(f"SST tombstone has a value at byte {offset} in {self.path}")
        key_start = _FIELDS.size
        key_end = key_start + key_length
        key = body[key_start:key_end]
        value = body[key_end:]
        return (key, Entry(sequence, value if operation == _PUT else None)), offset + _LENGTH.size + body_length + _CRC.size


def _sync_directory(directory: Path) -> None:
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    fd = os.open(directory, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
