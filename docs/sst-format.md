# SST format, version 1

Each immutable table is stored as `sst-<random-id>.sst`. The manifest lists the live tables; filenames in the directory do not determine liveness. Integers are unsigned and big-endian. Record checksums use `zlib.crc32` (CRC-32/IEEE).

The file starts with the 8-byte magic/version value `RDBSST01`. It is followed by sorted, unique-key records:

| Field | Size | Description |
|---|---:|---|
| Body length | 4 bytes | Bytes in the body |
| Operation | 1 byte | `1` = value; `2` = tombstone |
| Sequence | 8 bytes | Global write sequence |
| Key length | 4 bytes | Key size in bytes |
| Value length | 4 bytes | Value size; must be zero for tombstones |
| Key | Variable | Key bytes |
| Value | Variable | Value bytes |
| CRC | 4 bytes | CRC-32 over the body length and body |

The reader validates every record and builds an in-memory sparse index with one sample per 32 records. Point lookups binary-search the samples, then scan at most one index interval in the common case. SST files are synced and renamed into place before the manifest can reference them.

This format is private to this project. It has no block compression, persisted Bloom filter, or block cache.
