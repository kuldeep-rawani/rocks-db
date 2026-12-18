# Manifest format, version 1

`MANIFEST.json` is the authoritative list of live SSTs and the highest sequence represented by those SSTs. It is a canonical JSON payload wrapped with a CRC-32 checksum of the canonical payload. The manifest is written to a temporary file, synced, atomically renamed over `MANIFEST.json`, and followed by a database-directory sync.

The payload contains:

- `version`: format version (`1`)
- `last_flushed_sequence`: WAL records through this sequence are represented by the SST state
- `sst_files`: live table names and each table's key bounds, maximum sequence, and entry count

The engine never treats an unlisted `.sst` as live. A crash after writing an SST but before manifest publication leaves an orphan that recovery ignores. A crash after manifest publication but before WAL checkpointing is safe because recovery skips WAL operations at or below `last_flushed_sequence`.

This project rewrites the complete manifest instead of using RocksDB's append-only MANIFEST records. It is easy to inspect, but has higher metadata write cost as the live file set grows.
