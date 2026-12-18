# RocksDB-inspired engine architecture

This project implements the essential local LSM-tree data path in Python. It follows the responsibilities and safety ordering used by RocksDB, while keeping file formats private to this project and leaving out production-scale features such as column families, transactions, replication, remote filesystems, and advanced compaction scheduling.

## Public API

```python
db = DB(path, write_buffer_size=4 * 1024 * 1024)
db.put(key: bytes, value: bytes)
db.get(key: bytes) -> bytes | None
db.delete(key: bytes)
db.iterator() -> Iterator[tuple[bytes, bytes]]
snapshot = db.snapshot()
db.flush()
db.compact()
db.close()
```

One process may open a database directory at a time. Calls on one handle are thread-safe. `close()` stops background work and flushes pending data. Snapshots are in-process, point-in-time views and do not survive reopen.

## Data path

1. A write is assigned the next global sequence number.
2. Its complete checksummed WAL record is appended and synced before it is applied to the active memtable or acknowledged.
3. When the active memtable exceeds its byte threshold, it is frozen as immutable and a new active memtable accepts writes.
4. A worker writes the oldest immutable memtable as a sorted SST, syncs it, and atomically renames it into place.
5. The worker durably publishes a manifest edit that adds the SST and advances the persisted sequence boundary.
6. Only after manifest publication may WAL records at or below that boundary be removed. Readers switch from the immutable memtable to the installed SST under the database lock.
7. Compaction merges SST inputs and atomically publishes the output plus input removal in the manifest before deleting obsolete files.

## Read path and versions

Point reads consult the active memtable, immutable memtables from newest to oldest, and SSTs from newest to oldest. Each entry includes a sequence number and is either a value or tombstone. A tombstone ends the lookup. SSTs are sorted and carry a sparse in-memory index built when opened; this is enough to learn indexed disk lookup without implementing RocksDB's block table.

Iteration merges the current visible key/value state in bytewise key order. A snapshot captures the sequence number and copies the visible state at that point. Copy-on-snapshot is intentionally simpler than RocksDB's version retention and makes snapshot correctness independent of later flushes and compactions, at the cost of memory proportional to snapshot contents.

## Persistent metadata and crash safety

- WAL records are checksummed and sequence-ordered. Recovery replays only records newer than the manifest's persisted sequence. An incomplete final frame is truncated; complete corruption fails open.
- SSTs are immutable and checksummed. A temporary SST is synced and renamed before metadata refers to it.
- The manifest is the authority for the live SST set. It is replaced atomically and directory-synced; recovery ignores orphan SSTs.
- After publishing a flush, WAL rewrite keeps only records newer than the manifest boundary. If a crash happens before manifest publication, the old WAL is intact. If it happens after publication but before WAL rewrite, replay skips already-persisted records. If it happens during/after atomic WAL replacement, the manifest plus retained newer records still describe the complete state.
- Compaction publishes output and input retirement in one manifest replacement. Obsolete inputs are unlinked only after that publication.

## Concurrency and background work

A database-wide reentrant lock protects sequence assignment, WAL append, memtable state, manifest changes, and visible file-set publication. One background worker serializes flush and compaction jobs. Slow SST construction happens while the immutable memtable remains readable; state changes become visible under the lock only after the manifest commit. A bounded immutable queue supplies write backpressure when storage work falls behind.

## Deliberate simplifications and risks

- One level of overlapping flush output plus a single compacted level; no tiered sizing policy or automatic score-based picker.
- A whole-state atomic JSON manifest instead of RocksDB's append-oriented MANIFEST/VersionEdit log. This is easy to inspect but grows with file count and rewrites metadata.
- Compact private file formats, not RocksDB-compatible formats.
- Copy-on-snapshot can consume substantial memory.
- Bloom filters and block caching are deferred until sparse-index SST behavior is correct and measured.
- An advisory POSIX process lock enforces the one-process-per-database rule; non-POSIX platforms are not supported yet.
- Python threads overlap file I/O but do not make CPU-bound encoding/compaction parallel under the GIL.

## Implementation and verification order

1. Lock down WAL replay/checkpoint semantics and atomic file helpers.
2. Implement SST encoding, validation, sparse indexes, and point lookup.
3. Implement manifest load/commit and reopen recovery from manifest plus WAL.
4. Add memtable freeze, background flush, and safe WAL checkpointing.
5. Add ordered iteration, snapshots, and full-input compaction.
6. Add concurrency, crash-point, corruption, and reopen tests; document operations and remaining limits.
