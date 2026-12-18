"""Atomic, checksummed description of the live SST set."""

from __future__ import annotations

import json
import os
import zlib
from pathlib import Path
from typing import Any


class Manifest:
    VERSION = 1

    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self.path = directory / "MANIFEST.json"
        if self.path.exists():
            self.payload = self._read()
        else:
            self.payload: dict[str, Any] = {
                "version": self.VERSION,
                "last_flushed_sequence": 0,
                "sst_files": [],
            }
            self.commit(self.payload)

    def commit(self, payload: dict[str, Any]) -> None:
        if payload.get("version") != self.VERSION:
            raise ValueError("unsupported manifest version")
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        document = {
            "payload": payload,
            "crc32": f"{zlib.crc32(canonical) & 0xffffffff:08x}",
        }
        encoded = json.dumps(document, sort_keys=True, separators=(",", ":")).encode()
        temp_path = self.path.with_suffix(".tmp")
        with temp_path.open("wb") as manifest_file:
            manifest_file.write(encoded)
            manifest_file.flush()
            os.fsync(manifest_file.fileno())
        os.replace(temp_path, self.path)
        self._sync_directory(self.directory)
        self.payload = payload

    def _read(self) -> dict[str, Any]:
        try:
            document = json.loads(self.path.read_bytes())
            if not isinstance(document, dict):
                raise ValueError("manifest document must be an object")
            payload = document["payload"]
            if not isinstance(payload, dict):
                raise ValueError("manifest payload must be an object")
            canonical = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
            expected_crc = f"{zlib.crc32(canonical) & 0xffffffff:08x}"
            if document["crc32"] != expected_crc:
                raise ValueError("manifest checksum mismatch")
            if payload.get("version") != self.VERSION:
                raise ValueError("unsupported manifest version")
            if not isinstance(payload.get("last_flushed_sequence"), int):
                raise ValueError("invalid manifest sequence")
            if payload["last_flushed_sequence"] < 0:
                raise ValueError("invalid manifest sequence")
            files = payload.get("sst_files")
            if not isinstance(files, list):
                raise ValueError("invalid manifest SST list")
            seen: set[str] = set()
            for item in files:
                if not isinstance(item, dict) or not isinstance(item.get("name"), str):
                    raise ValueError("invalid manifest SST entry")
                name = item["name"]
                if Path(name).name != name or not name.endswith(".sst") or name in seen:
                    raise ValueError("invalid or duplicate SST filename in manifest")
                seen.add(name)
            return payload
        except (KeyError, TypeError, json.JSONDecodeError) as exc:
            raise ValueError(f"invalid manifest at {self.path}") from exc

    @staticmethod
    def _sync_directory(directory: Path) -> None:
        flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
        directory_fd = os.open(directory, flags)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
