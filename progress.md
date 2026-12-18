# Project progress

## Current status

- **State:** integrated core LSM engine implemented; tests passing
- **Last updated:** 2026-12-19
- **Next:** code walkthrough, followed by measured Bloom-filter/cache experiments if desired

## Implemented

- Distribution name `rocks-db`; import package `rocks_db`; Python 3.10+.
- Byte-key/value `DB(path)` API with monotonically increasing sequence numbers and tombstones.
- Checksummed WAL with per-write sync, tail recovery, fail-stop behavior after uncertain I/O, and checkpoint rewrite.
- Active and immutable memtables, bounded immutable queue, backpressure, and a background flush worker.
- Sorted, checksummed SST files with sparse in-memory indexes.
- Atomic checksummed manifest publication; recovery ignores orphan SST files.
- Full-input compaction, ordered iteration, and stable in-process snapshots.
- Thread-safe operations on one handle and an advisory POSIX lock preventing two processes from opening the same directory.
- Architecture and private WAL/SST/manifest format documentation.

## Verification

Run:

```sh
PYTHONPATH=src python -m unittest discover -s tests -v
python -m compileall -q src tests
```

The integrated suite covers API behavior, recovery, corruption, flush and compaction, snapshots, sparse-index reads, process locking, concurrent writers, and failures at manifest/WAL publication boundaries.

## Roadmap coverage

| Milestone | Status | Notes |
|---|---|---|
| 1. API and sequence numbers | Complete | Byte API, tombstones, sequence ordering |
| 2. WAL and recovery | Complete | Single WAL, fsync each operation, checkpoint rewrite |
| 3. Memtable lifecycle | Complete | Dict-based active/immutable tables; background flush |
| 4. SST files and reads | Complete | Private sorted format, checksums, sparse index |
| 5. Manifest and installation | Complete | Atomic whole-state JSON manifest; ignores orphans |
| 6. Compaction | Complete, simplified | Merges the full installed SST set into one output |
| 7. Iterators and snapshots | Complete, simplified | Iterators and copy-on-snapshot views |
| 8. Read-path improvements | Partial | Sparse index implemented; Bloom filter and block cache deferred |
| 9. Background work and concurrency | Core path complete | One flush/compaction worker; global lock; not production tuned |

## Known limitations

- No Bloom filters, block cache, compression, batching, transactions, column families, replication, or RocksDB-compatible files.
- One whole-state manifest rewrite and one active WAL; useful for learning but metadata and WAL operations will not scale like RocksDB.
- Snapshot copies use memory proportional to visible database size.
- A global lock serializes foreground reads and writes; background SST construction overlaps writes, but Python CPU work remains GIL-bound.
- POSIX `flock` is required. Network filesystems and platforms without these durability semantics are not supported.
- File formats are version 1 and have no migration/upgrade framework yet.
