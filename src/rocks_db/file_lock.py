"""Advisory process lock for a database directory."""

from __future__ import annotations

import os
from pathlib import Path

try:
    import fcntl
except ImportError:  # pragma: no cover - exercised only on non-POSIX hosts
    fcntl = None  # type: ignore[assignment]


class DatabaseLock:
    def __init__(self, directory: Path) -> None:
        if fcntl is None:
            raise NotImplementedError("database process locking currently requires POSIX flock")
        self.path = directory / "LOCK"
        self._fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(self._fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            os.close(self._fd)
            raise RuntimeError(f"database is already open: {directory}") from exc
        self._closed = False

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            os.close(self._fd)
