"""Create a small database and print its in-memory and on-disk state.

The script uses private fields for teaching/inspection. They are not part of
the supported public API and may change as the storage engine evolves.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

# Support running this example directly from a source checkout without first
# installing the package in editable mode.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from rocks_db import DB


def display_memtable(db: DB) -> None:
    print("Active memtable:")
    for key, entry in sorted(db._active.items()):
        value = "<TOMBSTONE>" if entry.value is None else repr(entry.value)
        print(f"  key={key!r} sequence={entry.sequence_number} value={value}")
    if not db._active:
        print("  <empty>")


def display_ssts(db: DB) -> None:
    if not db._sst_files:
        print("SST files: <none>")
        return
    print("SST files:")
    for descriptor, reader in db._sst_files:
        print(f"  {descriptor['name']}")
        for key, entry in reader.entries():
            value = "<TOMBSTONE>" if entry.value is None else repr(entry.value)
            print(f"    key={key!r} sequence={entry.sequence_number} value={value}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--path",
        type=Path,
        help="use a new, empty database directory (default: the project root)",
    )
    args = parser.parse_args()

    path = args.path if args.path is not None else PROJECT_ROOT
    if args.path is not None and path.exists() and (not path.is_dir() or any(path.iterdir())):
        parser.error(f"{path} must be a new or empty directory")
    if args.path is None and not (path / "MANIFEST.json").exists():
        if (path / "wal.log").exists() or any(path.glob("*.sst")):
            parser.error("project root contains database files but no MANIFEST.json")
    path.mkdir(parents=True, exist_ok=True)

    print(f"Database directory: {path.resolve()}")
    db = DB(path, write_buffer_size=1024 * 1024)
    try:
        print("\n1. Write two keys and flush the first memtable")
        db.put(b"color", b"red")
        db.put(b"count", b"one")
        display_memtable(db)
        db.flush()
        display_ssts(db)
        print("Manifest after first flush:")
        print(json.dumps(db._manifest.payload, indent=2, sort_keys=True))

        print("\n2. Overwrite one key and delete the other")
        db.put(b"color", b"blue")
        db.delete(b"count")
        display_memtable(db)
        print("WAL bytes before second flush:")
        print((path / "wal.log").read_bytes().hex(" "))
        print("Visible database view:", list(db.iterator()))

        print("\n3. Flush the second memtable")
        db.flush()
        display_ssts(db)
        print("Manifest after second flush:")
        print(json.dumps(db._manifest.payload, indent=2, sort_keys=True))
        print("WAL bytes after checkpoint:")
        print((path / "wal.log").read_bytes().hex(" "))

        print("\n4. Compact all SST files")
        db.compact()
        display_ssts(db)
        print("Manifest after compaction:")
        print(json.dumps(db._manifest.payload, indent=2, sort_keys=True))
    finally:
        db.close()

    print("\n5. Reopen and read the persisted state")
    with DB(path) as reopened:
        print("Visible database view:", list(reopened.iterator()))
        print("color:", reopened.get(b"color"))
        print("count:", reopened.get(b"count"))

    print("\nFiles on disk:")
    for file_path in sorted(path.iterdir()):
        if file_path.is_file() and (
            file_path.name in {"LOCK", "MANIFEST.json", "wal.log"}
            or file_path.name.startswith("sst-")
        ):
            print(f"  {file_path.name}: {file_path.stat().st_size} bytes")


if __name__ == "__main__":
    main()
