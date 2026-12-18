"""Checksummed, append-only write-ahead log with safe checkpoint rewriting."""

from __future__ import annotations

import os
import struct
import zlib
from collections.abc import Callable
from pathlib import Path

MAGIC = b"RDBWAL01"
PUT = 1
DELETE = 2

_FRAME_LENGTH = struct.Struct(">I")
_RECORD_FIELDS = struct.Struct(">BQII")
_CHECKSUM = struct.Struct(">I")
_MIN_RECORD_LENGTH = _RECORD_FIELDS.size
_MAX_U32 = (1 << 32) - 1


class WAL:
    """One active WAL file. Mutations are synced before ``append`` returns."""

    def __init__(
        self,
        directory: Path,
        apply_record: Callable[[int, int, bytes, bytes], None],
        checkpoint_sequence: int = 0,
    ) -> None:
        directory.mkdir(parents=True, exist_ok=True)
        if not directory.is_dir():
            raise NotADirectoryError(directory)
        self.path = directory / "wal.log"
        self._directory = directory
        self._fd = self._open_fd()
        self._closed = False
        try:
            self._prepare_header()
            self._recover(apply_record, checkpoint_sequence)
        except BaseException:
            os.close(self._fd)
            self._closed = True
            raise

    def append(self, operation: int, sequence_number: int, key: bytes, value: bytes) -> None:
        if len(key) > _MAX_U32 or len(value) > _MAX_U32:
            raise ValueError("key or value is too large for the WAL format")
        if operation == DELETE and value:
            raise ValueError("delete records cannot contain a value")
        body = _RECORD_FIELDS.pack(operation, sequence_number, len(key), len(value)) + key + value
        if len(body) > _MAX_U32:
            raise ValueError("WAL record is too large")
        length = _FRAME_LENGTH.pack(len(body))
        checksum = _CHECKSUM.pack(zlib.crc32(length + body) & _MAX_U32)
        self._write_all(self._fd, length + body + checksum)
        os.fsync(self._fd)

    def rewrite_after(self, checkpoint_sequence: int) -> None:
        """Atomically retain only records newer than a durable manifest checkpoint."""
        temp_path = self.path.with_suffix(".rewrite")
        temp_fd = os.open(temp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            self._write_all(temp_fd, MAGIC)
            file_size = os.fstat(self._fd).st_size
            offset = len(MAGIC)
            while offset < file_size:
                length_bytes = os.pread(self._fd, _FRAME_LENGTH.size, offset)
                if len(length_bytes) != _FRAME_LENGTH.size:
                    raise ValueError("WAL changed or became truncated during rewrite")
                (body_length,) = _FRAME_LENGTH.unpack(length_bytes)
                total_length = _FRAME_LENGTH.size + body_length + _CHECKSUM.size
                frame = os.pread(self._fd, total_length, offset)
                if len(frame) != total_length:
                    raise ValueError("WAL changed or became truncated during rewrite")
                body = frame[_FRAME_LENGTH.size:-_CHECKSUM.size]
                _, sequence, _, _ = _RECORD_FIELDS.unpack_from(body)
                if sequence > checkpoint_sequence:
                    self._write_all(temp_fd, frame)
                offset += total_length
            os.fsync(temp_fd)
        except BaseException:
            os.close(temp_fd)
            try:
                os.unlink(temp_path)
            except FileNotFoundError:
                pass
            raise
        os.close(temp_fd)

        old_fd = self._fd
        os.replace(temp_path, self.path)
        self._sync_directory(self._directory)
        self._fd = self._open_fd()
        os.close(old_fd)

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            os.close(self._fd)

    def _open_fd(self) -> int:
        flags = os.O_RDWR | os.O_CREAT | os.O_APPEND
        if hasattr(os, "O_BINARY"):
            flags |= os.O_BINARY
        return os.open(self.path, flags, 0o600)

    def _prepare_header(self) -> None:
        size = os.fstat(self._fd).st_size
        if size == 0:
            self._write_all(self._fd, MAGIC)
            os.fsync(self._fd)
            self._sync_directory_chain(self._directory)
        elif size < len(MAGIC):
            raise ValueError(f"incomplete WAL header in {self.path}")
        elif os.pread(self._fd, len(MAGIC), 0) != MAGIC:
            raise ValueError(f"invalid WAL header in {self.path}")

    def _recover(
        self,
        apply_record: Callable[[int, int, bytes, bytes], None],
        checkpoint_sequence: int,
    ) -> None:
        file_size = os.fstat(self._fd).st_size
        offset = len(MAGIC)
        previous_sequence: int | None = None
        truncate_tail = False
        while offset < file_size:
            start = offset
            remaining = file_size - offset
            length_bytes = os.pread(self._fd, _FRAME_LENGTH.size, offset)
            if len(length_bytes) < _FRAME_LENGTH.size:
                truncate_tail = True
                break
            (body_length,) = _FRAME_LENGTH.unpack(length_bytes)
            if body_length < _MIN_RECORD_LENGTH:
                raise ValueError(f"invalid WAL record length at byte {offset}")
            frame_length = _FRAME_LENGTH.size + body_length + _CHECKSUM.size
            if frame_length > remaining:
                truncate_tail = True
                break
            body = os.pread(self._fd, body_length, offset + _FRAME_LENGTH.size)
            checksum_bytes = os.pread(
                self._fd, _CHECKSUM.size, offset + _FRAME_LENGTH.size + body_length
            )
            if len(body) != body_length or len(checksum_bytes) != _CHECKSUM.size:
                truncate_tail = True
                break
            (stored_checksum,) = _CHECKSUM.unpack(checksum_bytes)
            if stored_checksum != (zlib.crc32(length_bytes + body) & _MAX_U32):
                raise ValueError(f"WAL checksum mismatch at byte {start}")

            operation, sequence, key_length, value_length = _RECORD_FIELDS.unpack_from(body)
            if _MIN_RECORD_LENGTH + key_length + value_length != body_length:
                raise ValueError(f"invalid WAL key/value lengths at byte {start}")
            if operation not in (PUT, DELETE):
                raise ValueError(f"unknown WAL operation {operation} at byte {start}")
            if operation == DELETE and value_length != 0:
                raise ValueError(f"delete WAL record has a value at byte {start}")
            if previous_sequence is None:
                if sequence < 1 or sequence > checkpoint_sequence + 1:
                    raise ValueError(f"unexpected first WAL sequence {sequence} at byte {start}")
            elif sequence != previous_sequence + 1:
                raise ValueError(f"non-contiguous WAL sequence {sequence} at byte {start}")

            key_start = _MIN_RECORD_LENGTH
            key_end = key_start + key_length
            if sequence > checkpoint_sequence:
                apply_record(operation, sequence, body[key_start:key_end], body[key_end:])
            previous_sequence = sequence
            offset += frame_length

        if truncate_tail:
            os.ftruncate(self._fd, offset)
            os.fsync(self._fd)

    @staticmethod
    def _write_all(fd: int, data: bytes) -> None:
        view = memoryview(data)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError("WAL write made no progress")
            view = view[written:]

    @staticmethod
    def _sync_directory_chain(directory: Path) -> None:
        current = directory
        while True:
            WAL._sync_directory(current)
            if current.parent == current:
                return
            current = current.parent

    @staticmethod
    def _sync_directory(directory: Path) -> None:
        flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
        directory_fd = os.open(directory, flags)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
