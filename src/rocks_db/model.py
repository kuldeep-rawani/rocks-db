"""Shared immutable version record."""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Entry:
    sequence_number: int
    value: bytes | None
