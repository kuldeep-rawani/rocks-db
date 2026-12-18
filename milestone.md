# Milestones

This project builds a small Python storage engine step by step, using Meta's RocksDB implementation as a reference. The goal is to learn the design and tradeoffs, not to reproduce RocksDB's C++ internals or file compatibility.

For each milestone, review the corresponding RocksDB code or documentation, write down the design and tradeoffs, then implement and verify that stage before moving on. Keep later features out until their milestone unless a small design decision is needed to avoid blocking future work.

## Milestone 1: byte key/value API and sequence numbers

**Scope**

- Define a small Python package and a database API: `put(key, value)`, `get(key)`, `delete(key)`, and `close()`.
- Accept byte keys and values, including empty byte strings; define errors for invalid input and use after close.
- Assign every mutation a monotonically increasing database-wide sequence number.
- Represent deletes as tombstones in the internal entry model, so later disk layers can distinguish deleted keys from keys that were never written.
- Do not spend implementation time learning basic dictionary behavior; focus on the API contract, sequence ordering, and representation needed by future milestones.

**Acceptance checks**

- API behavior is documented and covered by unit tests for put/get, overwrite, delete, byte keys, empty values, sequence ordering, and close behavior.
- The initial version makes no persistence or crash-recovery promise.

**RocksDB reference and learning questions**

- Read the overview and inspect the `DB::Put` / `DB::Delete` path and sequence publication in `db/db_impl`.
- RocksDB's sequence number is globally ordered and versions may live in several structures. What is the smallest representation that leaves room for snapshots without implementing history yet?
- Performance note: avoid adding locking or batch machinery before concurrency and batching are in scope; revisit this when defining the write contract.

## Milestone 2: write-ahead log and recovery

**Scope**

- Append framed put/delete records before applying them to the in-memory state.
- Include record type, sequence number, key/value lengths, and a checksum in a documented, versioned format. The implemented format is in [`docs/wal-format.md`](docs/wal-format.md).
- Replay complete records in order on open. Ignore an incomplete final record, but report corruption in the middle of the log.
- State the durability contract clearly. Start with synchronous writes (`flush`/`fsync` before acknowledging) unless measurements or learning goals motivate a configurable policy.
- Add controlled fault injection around record append, sync, and in-memory apply.

**Acceptance checks**

- Reopen restores acknowledged writes and deletes under the selected sync policy.
- Recovery handles truncated final records and rejects damaged interior records.
- Fault-injection tests establish which writes may survive each simulated crash point.

**RocksDB reference and learning questions**

- Read [WAL overview](https://github.com/meta/rocksdb/wiki/Write-Ahead-Log-(WAL)) and [WAL file format](https://github.com/meta/rocksdb/wiki/Write-Ahead-Log-File-Format); inspect WAL writing and recovery code.
- RocksDB includes batching, multiple WALs, and recovery modes. Which complexity is for scale or feature breadth, and which is required for correctness in this single-process engine?
- Performance note: syncing every write is simple and strong but expensive. Measure before considering group commit; document any weaker durability policy precisely.

## Milestone 3: memtable lifecycle and immutable flush input

**Scope**

- Use a dictionary for the active memtable and sort entries when preparing a flush.
- When a configured byte threshold is reached, freeze the active table as immutable and accept later writes into a new active table.
- Read active state first, then immutable tables newest to oldest; tombstones stop older values from being returned.
- Keep WAL recovery and memtable sequence boundaries consistent so a future flush can safely retire covered log records.

**Acceptance checks**

- Writes continue into a new active table while prior immutable tables remain readable.
- Reads select the newest version across all in-memory tables, including deletes.
- Buffer sizing and freeze boundaries have deterministic tests.

**RocksDB reference and learning questions**

- Read [MemTable](https://github.com/meta/rocksdb/wiki/MemTable); inspect memtable switching, immutable queues, and flush scheduling.
- RocksDB's default memtable is a skip list and supports concurrent reads/writes. A Python dictionary is a deliberate learning shortcut; what workloads would make it inadequate?
- Performance note: Python object overhead means logical key/value byte counts understate memory use. Track this as a limitation of a simple threshold.

## Milestone 4: SST files and reads from disk

**Scope**

- Define and document a small, versioned SST format with sorted records, lengths, sequence numbers, tombstones, and checksums.
- Flush a sorted immutable memtable into an immutable SST.
- Build an in-memory sparse index that directs point lookups to a nearby record.
- Search active memory, immutable memory, then SSTs newest to oldest; a tombstone ends the search.
- Validate format bounds before allocating or seeking based on on-disk lengths.

**Acceptance checks**

- Reopen, missing keys, overwrites, deletes, truncated files, invalid lengths, and checksum errors are tested.
- Reads return the latest correct version across memory and disk.
- SST format and index tradeoffs are documented.

**RocksDB reference and learning questions**

- Read [BlockBasedTable format](https://github.com/meta/rocksdb/wiki/Rocksdb-BlockBasedTable-Format); inspect table building, block reading, and table indexes.
- RocksDB's block format supports compression, filters, and richer metadata. Which costs are justified only at larger scale?
- Performance note: a sparse index trades memory for disk reads; benchmark index spacing instead of assuming one setting fits all.

## Milestone 5: manifest and crash-safe file installation

**Scope**

- Track live SST files in a manifest; never infer liveness from filenames alone.
- Write and sync an SST, install it with an atomic rename, then publish a durable manifest edit that adds it to the database state.
- On recovery, load manifest state and replay only WAL operations not represented by installed SSTs.
- Define cleanup for orphan temporary/output files without deleting files still referenced by durable metadata.
- Inject crashes at each file/metadata transition.

**Acceptance checks**

- Every simulated crash opens as either the previous valid state or the fully installed new state.
- Recovery never references a missing SST and ignores unreferenced files.
- Directory metadata sync requirements are documented for supported platforms.

**RocksDB reference and learning questions**

- Inspect `VersionEdit`, `VersionSet`, manifest writing, and `SetCurrentFile` / file installation paths in RocksDB.
- Atomic rename alone does not necessarily make directory entry changes durable. Verify the needed ordering and platform behavior rather than treating rename as a complete transaction.
- Performance note: metadata syncs add latency; do not weaken ordering without a crash-recovery argument and tests.

## Milestone 6: leveled compaction

**Scope**

- Begin with overlapping L0 SSTs and compact selected inputs into sorted L1 outputs.
- For duplicate keys, preserve the newest sequence number; retain tombstones while older files may still contain values they hide.
- Publish output and input removal in one manifest edit; delete obsolete inputs only after the new version is safely installed and no reader uses them.
- Start with explicit/manual compaction before adding a background scheduler.

**Acceptance checks**

- Duplicate keys, tombstones, repeated compactions, and crashes before/after metadata publication preserve correct reads.
- Repeated compaction does not leak obsolete files indefinitely or delete live files.
- Selection policy and its space/read amplification tradeoffs are documented.

**RocksDB reference and learning questions**

- Read [Leveled Compaction](https://github.com/meta/rocksdb/wiki/Leveled-Compaction); inspect compaction picking and output installation.
- Leveled compaction reduces read amplification but can cause write amplification and stalls. Track those tradeoffs before tuning a policy.
- Snapshot support changes which versions and tombstones can be dropped; do not discard history needed by a future snapshot milestone.

## Milestone 7: iterators and snapshots

**Scope**

- Add ordered iteration by merging sorted sources and suppressing older duplicate versions and tombstones.
- Capture a snapshot sequence number and make reads/iteration see only entries at or below it.
- Retain old versions and tombstones during compaction while an active snapshot needs them.
- Define iterator and snapshot lifetimes and close/release behavior.

**Acceptance checks**

- Iteration ordering and visibility are correct across active/immutable memtables and SST files.
- A snapshot remains stable across writes, deletes, flushes, and compactions.
- Releasing the final relevant snapshot allows later compaction to discard obsolete history.

**RocksDB reference and learning questions**

- Read the [overview's iterators and snapshots section](https://github.com/meta/rocksdb/wiki/RocksDB-Overview#gets-iterators-and-snapshots); inspect snapshot sequence tracking and compaction visibility rules.
- Snapshot retention can increase disk use. Expose enough observability to explain pinned history and avoid silently unbounded growth.

## Milestone 8: read-path improvements

**Scope**

- Add Bloom filters to SSTs to skip point lookups for absent keys.
- Benchmark first, then consider block-based SST layout and a bounded block cache.
- Keep optimization code behind documented options only where the option teaches or measures a real tradeoff.

**Acceptance checks**

- Correctness tests are independent of benchmarks and run with filters/cache both enabled and disabled.
- Benchmarks cover present and absent point lookups, writes, memory use, and representative key/value sizes.
- Results and benchmark setup are recorded so changes can be compared.

**RocksDB reference and learning questions**

- Study RocksDB block-based tables, Bloom filters, and block cache behavior.
- Bloom filters can reduce disk reads but consume memory and have false positives. Choose parameters from measured workloads.
- Avoid optimizing Python overhead blindly; measure end-to-end behavior and identify whether storage I/O, decoding, or object allocation dominates.

## Milestone 9: background work and concurrency

**Scope**

- Move flush and compaction to background workers while writes use a new active memtable.
- Define synchronization and immutable version publication for reads, writes, metadata updates, and file retirement.
- Add backpressure when immutable memtables or L0 files accumulate faster than workers can drain them.
- Define shutdown behavior for queued work and failures from background workers.

**Acceptance checks**

- Stress concurrent reads/writes, delayed flush/compaction, shutdown with queued work, and crashes during background work.
- Readers never observe partially installed versions or files retired while still in use.
- Backpressure behavior is documented and tested.

**RocksDB reference and learning questions**

- Inspect RocksDB's background job scheduling, write stalls, version references, and shutdown paths.
- Python threading may not improve CPU-bound work because of the GIL; it can still overlap I/O. Measure before choosing threads versus processes or synchronous work.
- Concurrency increases correctness risk sharply; preserve deterministic fault-injection and stress tests as first-class tools.

## Initial non-goals

- Column families, transactions, cross-process snapshots, compression, remote storage, replication, and RocksDB-compatible file formats.
- A skip-list memtable unless it becomes a separate, clearly scoped experiment.
- Background scheduling before the synchronous flush and compaction paths are crash-safe.

These non-goals can change if a feature teaches a distinct storage-engine concept or is needed to make the eventual database useful and reliable. Any roadmap change should explain the new scope and its effect on earlier guarantees.
