# WAL format, version 1

The database stores one append-only write-ahead log at `<database directory>/wal.log`. All integers are unsigned and big-endian unless specified otherwise. The implementation uses Python's `zlib.crc32` checksum (CRC-32/IEEE); it does not use RocksDB's CRC32C implementation or its block-fragment format.

## File header

The file begins with the 8-byte magic/version value:

```text
52 44 42 57 41 4c 30 31   ASCII "RDBWAL01"
```

## Record frame

Each record is encoded as:

| Field | Size | Description |
|---|---:|---|
| Body length | 4 bytes | Number of bytes in the body; does not include this field or the checksum |
| Body | Variable | Operation, sequence number, lengths, and key/value bytes |
| Checksum | 4 bytes | CRC-32 of the body-length field followed by the body |

The body is:

| Field | Size | Description |
|---|---:|---|
| Operation | 1 byte | `1` = put; `2` = delete |
| Sequence number | 8 bytes | Database-wide sequence number |
| Key length | 4 bytes | Number of bytes in the key |
| Value length | 4 bytes | Number of bytes in the value |
| Key | `key length` bytes | Key bytes, including zero bytes if present |
| Value | `value length` bytes | Put value; zero bytes for a delete |

An empty put value is valid and distinguished from a delete by the operation byte. A delete record carries an empty value and is replayed as a tombstone. Sequence numbers are contiguous. After checkpointing, the WAL may begin at the checkpoint sequence plus one; before a checkpoint is published, it can still contain older records.

## Write and recovery rules

For each mutation, the database appends one complete frame and calls `fsync` before applying the operation to memory or returning success. On initial WAL creation, it also syncs the directory chain containing the new file. If append, sync, or the subsequent in-memory publication raises an error, the current database object stops accepting operations; the result may be indeterminate if the record reached the file before the error. Reopen to recover the state that is actually present in the WAL.

Recovery validates the header, frame sizes, checksum, operation, key/value lengths, and contiguous sequence ordering. It replays only records newer than the sequence boundary in `MANIFEST.json`. A physically incomplete final frame is truncated to the end of the last valid frame. A complete frame with a bad checksum or invalid contents fails database open, including when it is the final frame. Records before a corrupt frame are not exposed by a successful open because open fails as a whole.

After an SST and its manifest edit durably cover a sequence range, the WAL is rewritten to retain only later records. The manifest is committed before this rewrite. Therefore recovery remains safe whether it finds the old WAL (and skips covered records) or the rewritten WAL.

## Deliberate limits

- One active WAL file, atomically rewritten at flush checkpoints; no multiple-log rotation.
- One open database process per directory, enforced with an advisory POSIX lock.
- Calls on a handle are synchronized; writes are serialized and each write syncs separately.
- One operation per record; no atomic multi-operation batches.
- No 32 KB physical blocks or fragmentation for large records.
- CRC-32 detects accidental corruption but is not a cryptographic integrity check.
- A corrupted frame length at EOF can be indistinguishable from a torn final frame; the current rule treats a declared record that extends beyond EOF as an incomplete tail.
- Synchronous `fsync` on every mutation prioritizes a simple durability guarantee over write throughput. Group commit is deferred until measured as worthwhile.
