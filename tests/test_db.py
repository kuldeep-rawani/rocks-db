import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from rocks_db import DB
from rocks_db.wal import MAGIC


class DBTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        self.path = Path(self.temp_dir.name) / "database"
        self.db = DB(self.path)

    def tearDown(self) -> None:
        self.db.close()

    def reopen(self) -> None:
        self.db.close()
        self.db = DB(self.path)

    def crash_without_reopen(self) -> None:
        with self.db._condition:
            self.db._stopping = True
            self.db._condition.notify_all()
        self.db._worker.join()
        self.db._wal.close()
        for _, reader in self.db._sst_files:
            reader.close()
        self.db._file_lock.close()
        self.db._closed = True

    def crash_and_reopen(self) -> None:
        self.crash_without_reopen()
        self.db = DB(self.path)

    def test_put_and_get_bytes(self) -> None:
        self.db.put(b"\x00key\xff", b"\x00value\xff")

        self.assertEqual(self.db.get(b"\x00key\xff"), b"\x00value\xff")

    def test_missing_key_returns_none(self) -> None:
        self.assertIsNone(self.db.get(b"missing"))

    def test_put_overwrites_previous_value(self) -> None:
        self.db.put(b"key", b"old")
        self.db.put(b"key", b"new")

        self.assertEqual(self.db.get(b"key"), b"new")
        self.assertEqual(self.db._active[b"key"].sequence_number, 2)

    def test_delete_hides_value_and_records_tombstone(self) -> None:
        self.db.put(b"key", b"value")
        self.db.delete(b"key")

        self.assertIsNone(self.db.get(b"key"))
        self.assertIsNone(self.db._active[b"key"].value)
        self.assertEqual(self.db._active[b"key"].sequence_number, 2)

    def test_delete_of_missing_key_advances_sequence(self) -> None:
        self.db.delete(b"missing")

        self.assertEqual(self.db._last_sequence, 1)
        self.assertIsNone(self.db.get(b"missing"))

    def test_mutations_receive_increasing_database_wide_sequences(self) -> None:
        self.db.put(b"first", b"1")
        self.db.put(b"second", b"2")
        self.db.delete(b"first")

        self.assertEqual(self.db._active[b"first"].sequence_number, 3)
        self.assertEqual(self.db._active[b"second"].sequence_number, 2)

    def test_empty_key_and_value_are_valid(self) -> None:
        self.db.put(b"", b"")

        self.assertEqual(self.db.get(b""), b"")

    def test_non_bytes_arguments_raise_type_error(self) -> None:
        with self.assertRaises(TypeError):
            self.db.put("key", b"value")  # type: ignore[arg-type]
        with self.assertRaises(TypeError):
            self.db.put(b"key", bytearray(b"value"))  # type: ignore[arg-type]
        with self.assertRaises(TypeError):
            self.db.get("key")  # type: ignore[arg-type]
        with self.assertRaises(TypeError):
            self.db.delete(bytearray(b"key"))  # type: ignore[arg-type]

    def test_close_is_idempotent_and_rejects_operations(self) -> None:
        self.db.close()
        self.db.close()

        with self.assertRaisesRegex(RuntimeError, "database is closed"):
            self.db.put(b"key", b"value")
        with self.assertRaisesRegex(RuntimeError, "database is closed"):
            self.db.get(b"key")
        with self.assertRaisesRegex(RuntimeError, "database is closed"):
            self.db.delete(b"key")

    def test_reopen_replays_latest_values_and_deletes(self) -> None:
        self.db.put(b"key", b"old")
        self.db.put(b"key", b"new")
        self.db.put(b"removed", b"value")
        self.db.delete(b"removed")

        self.reopen()

        self.assertEqual(self.db.get(b"key"), b"new")
        self.assertIsNone(self.db.get(b"removed"))
        self.assertEqual(self.db._last_sequence, 4)

    def test_truncated_final_record_is_discarded(self) -> None:
        self.db.put(b"complete", b"value")
        self.crash_without_reopen()
        wal_path = self.path / "wal.log"
        with wal_path.open("ab") as wal_file:
            wal_file.write(b"\x00\x00")

        self.db = DB(self.path)

        self.assertEqual(self.db.get(b"complete"), b"value")
        self.assertEqual(self.db._last_sequence, 1)

    def test_incomplete_wal_header_fails_open(self) -> None:
        self.crash_without_reopen()
        with (self.path / "wal.log").open("r+b") as wal_file:
            wal_file.truncate(4)

        with self.assertRaisesRegex(ValueError, "incomplete WAL header"):
            DB(self.path)

    def test_partial_record_append_is_repaired_on_reopen(self) -> None:
        original_write = os.write
        first_write = True

        def partial_then_fail(fd: int, data: bytes) -> int:
            nonlocal first_write
            if first_write:
                first_write = False
                return original_write(fd, data[:10])
            raise OSError("injected partial append failure")

        with patch("rocks_db.wal.os.write", side_effect=partial_then_fail):
            with self.assertRaisesRegex(OSError, "partial append"):
                self.db.put(b"torn", b"record")

        with self.assertRaisesRegex(RuntimeError, "unusable"):
            self.db.get(b"torn")

        self.crash_and_reopen()

        self.assertIsNone(self.db.get(b"torn"))
        self.assertEqual(self.db._last_sequence, 0)

    def test_checksum_corruption_in_middle_of_log_fails_open(self) -> None:
        self.db.put(b"first", b"1")
        self.db.put(b"second", b"2")
        self.crash_without_reopen()

        wal_path = self.path / "wal.log"
        with wal_path.open("r+b") as wal_file:
            wal_file.seek(len(MAGIC) + 4 + 17)
            original = wal_file.read(1)
            wal_file.seek(-1, os.SEEK_CUR)
            wal_file.write(bytes([original[0] ^ 0x01]))

        with self.assertRaisesRegex(ValueError, "checksum mismatch"):
            DB(self.path)

    def test_complete_bad_checksum_at_tail_fails_open(self) -> None:
        self.db.put(b"key", b"value")
        self.crash_without_reopen()

        wal_path = self.path / "wal.log"
        with wal_path.open("r+b") as wal_file:
            wal_file.seek(-1, os.SEEK_END)
            last_byte = wal_file.read(1)
            wal_file.seek(-1, os.SEEK_END)
            wal_file.write(bytes([last_byte[0] ^ 0x01]))

        with self.assertRaisesRegex(ValueError, "checksum mismatch"):
            DB(self.path)

    def test_append_failure_leaves_database_unusable_and_record_absent(self) -> None:
        with patch("rocks_db.wal.os.write", side_effect=OSError("injected append failure")):
            with self.assertRaisesRegex(OSError, "append failure"):
                self.db.put(b"key", b"value")

        with self.assertRaisesRegex(RuntimeError, "unusable"):
            self.db.put(b"other", b"value")

        self.crash_and_reopen()

        self.assertIsNone(self.db.get(b"key"))
        self.assertEqual(self.db._last_sequence, 0)

    def test_sync_failure_has_indeterminate_outcome_but_requires_reopen(self) -> None:
        with patch("rocks_db.wal.os.fsync", side_effect=OSError("injected sync failure")):
            with self.assertRaisesRegex(OSError, "sync failure"):
                self.db.put(b"key", b"value")

        with self.assertRaisesRegex(RuntimeError, "unusable"):
            self.db.get(b"key")

        self.crash_and_reopen()

        # The full record reached the file before the injected sync failure.
        self.assertEqual(self.db.get(b"key"), b"value")
        self.assertEqual(self.db._last_sequence, 1)

    def test_failure_after_sync_before_memory_apply_recovers_record(self) -> None:
        append = self.db._wal.append

        def append_then_fail(*args: object) -> None:
            append(*args)  # type: ignore[arg-type]
            raise OSError("injected after sync before memory update")

        with patch.object(self.db._wal, "append", side_effect=append_then_fail):
            with self.assertRaisesRegex(OSError, "before memory update"):
                self.db.put(b"key", b"value")

        with self.assertRaisesRegex(RuntimeError, "unusable"):
            self.db.get(b"key")

        self.reopen()

        self.assertEqual(self.db.get(b"key"), b"value")
        self.assertEqual(self.db._last_sequence, 1)

    def test_memory_update_failure_requires_reopen_and_replays_record(self) -> None:
        class FailingEntries(dict[bytes, object]):
            def __setitem__(self, key: bytes, value: object) -> None:
                raise MemoryError("injected memory update failure")

        self.db._active = FailingEntries()  # type: ignore[assignment]
        with self.assertRaisesRegex(MemoryError, "memory update failure"):
            self.db.put(b"key", b"value")

        with self.assertRaisesRegex(RuntimeError, "unusable"):
            self.db.get(b"key")

        self.crash_and_reopen()

        self.assertEqual(self.db.get(b"key"), b"value")
        self.assertEqual(self.db._last_sequence, 1)


if __name__ == "__main__":
    unittest.main()
