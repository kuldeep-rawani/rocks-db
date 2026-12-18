# RocksDB in Python

A step-by-step educational storage engine in Python, guided by the architecture and implementation of [Meta's RocksDB](https://github.com/meta/rocksdb).

The project implements the core local LSM-tree path: a durable write-ahead log, active and immutable memtables, sorted string tables (SSTs), a manifest, background flush, compaction, ordered iteration, and snapshots. It is not intended to read or write RocksDB's native files.

## Project status

The integrated core engine is implemented. See [`architecture.md`](architecture.md) for the data flow and safety rules, [`milestone.md`](milestone.md) for the original learning roadmap, and [`progress.md`](progress.md) for coverage and limitations. The private [WAL](docs/wal-format.md), [SST](docs/sst-format.md), and [manifest](docs/manifest-format.md) formats are documented separately.

## Quick example

```python
from rocks_db import DB

db = DB("./example-db")
db.put(b"name", b"Ada")
assert db.get(b"name") == b"Ada"
db.delete(b"name")
assert db.get(b"name") is None
db.close()
```

Reopen the same directory with `DB("./example-db")` to restore its state from the manifest, SSTs, and any newer WAL records. Each successful mutation is synced before it returns. `close()` flushes pending writes and stops the background worker.

## Learning approach

The implementation follows the original learning milestones, but the integrated engine is now available to explore as a whole:

1. Read the relevant RocksDB design notes and implementation paths.
2. Write and review the design for this Python version, including tradeoffs and limitations.
3. Read the corresponding implementation and tests together.
4. Use the architecture and format documents to trace data and recovery.
5. Treat future optimization work as measurement-led follow-up.

The goal is to understand essential storage-engine ideas with a small implementation. RocksDB includes extensive configuration and production machinery beyond this project's scope.

## Development and test commands

The package uses Python's built-in `unittest`, so the first milestones need no third-party test dependency:

```sh
# Install the project in editable mode
python -m pip install -e .

# Run all tests
python -m unittest discover -s tests -v

# Run one test module (adjust the filename as modules are added)
python -m unittest discover -s tests -p 'test_db.py' -v

# Run the storage inspection example (creates database files in the project root)
python examples/inspect_db.py

# Check Python syntax without running the application
python -m compileall -q src tests
```

The default example stores `MANIFEST.json`, `wal.log`, and SSTs directly in the project root. To use a separate empty directory instead, pass `--path ./another-demo-dir`.

Benchmarks and Bloom/block-cache experiments remain follow-up work; keep them separate from correctness tests.

## Roadmap

See [`milestone.md`](milestone.md) for the full roadmap:

1. Byte key/value API and sequence numbers
2. Write-ahead log and recovery
3. Memtable lifecycle and immutable flush input
4. SST files and reads from disk
5. Manifest and crash-safe file installation
6. Leveled compaction
7. Iterators and snapshots
8. Read-path improvements
9. Background work and concurrency

## Initial non-goals

Column families, transactions, cross-process snapshots, compression, remote storage, replication, and RocksDB-compatible file formats are out of scope initially. The roadmap can change when a feature adds a distinct learning goal or is needed for a reliable, useful storage engine.
