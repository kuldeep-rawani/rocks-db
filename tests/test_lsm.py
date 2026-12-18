import tempfile
import concurrent.futures
import unittest
from pathlib import Path
from unittest.mock import patch

from rocks_db import DB


class LSMTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        self.path = Path(self.temp_dir.name) / "db"
        self.db = DB(self.path, write_buffer_size=1)

    def tearDown(self) -> None:
        if self.db is not None:
            self.db.close()

    def crash(self) -> None:
        with self.db._condition:
            self.db._stopping = True
            self.db._condition.notify_all()
        self.db._worker.join(timeout=5)
        if self.db._worker.is_alive():
            self.fail("background worker did not stop")
        self.db._wal.close()
        for _, reader in self.db._sst_files:
            reader.close()
        self.db._file_lock.close()
        self.db._closed = True

    def reopen(self) -> None:
        self.db.close()
        self.db = DB(self.path, write_buffer_size=1)

    def test_automatic_flush_and_reopen_from_sst(self) -> None:
        self.db.put(b"key", b"first value")
        self.db.put(b"key", b"second value")
        self.db.put(b"other", b"other value")
        self.db.flush()

        self.assertGreaterEqual(len(list(self.path.glob("*.sst"))), 1)
        self.assertEqual(self.db.get(b"key"), b"second value")
        self.reopen()

        self.assertEqual(self.db.get(b"key"), b"second value")
        self.assertEqual(self.db.get(b"other"), b"other value")

    def test_sparse_index_finds_keys_across_sst(self) -> None:
        self.db.close()
        self.db = DB(self.path, write_buffer_size=1_000_000)
        for number in range(100):
            key = f"key-{number:03}".encode()
            self.db.put(key, str(number).encode())
        self.db.flush()

        for number in (0, 31, 32, 63, 64, 99):
            key = f"key-{number:03}".encode()
            self.assertEqual(self.db.get(key), str(number).encode())
        self.assertIsNone(self.db.get(b"key-100"))

    def test_iterator_is_sorted_and_snapshot_stays_stable(self) -> None:
        self.db.put(b"b", b"old-b")
        self.db.put(b"a", b"old-a")
        snapshot = self.db.snapshot()

        self.db.put(b"b", b"new-b")
        self.db.delete(b"a")
        self.db.put(b"c", b"new-c")
        self.db.flush()
        self.db.compact()

        self.assertEqual(snapshot.get(b"a"), b"old-a")
        self.assertEqual(snapshot.get(b"b"), b"old-b")
        self.assertEqual(list(snapshot.iterator()), [(b"a", b"old-a"), (b"b", b"old-b")])
        self.assertEqual(list(self.db.iterator()), [(b"b", b"new-b"), (b"c", b"new-c")])

    def test_compaction_keeps_newest_value_and_removes_deleted_key(self) -> None:
        self.db.put(b"key", b"v1")
        self.db.flush()
        self.db.put(b"key", b"v2")
        self.db.flush()
        self.db.put(b"removed", b"old")
        self.db.flush()
        self.db.delete(b"removed")
        self.db.flush()

        self.assertGreaterEqual(len(list(self.path.glob("*.sst"))), 4)
        self.db.compact()
        self.assertEqual(len(list(self.path.glob("*.sst"))), 1)
        self.assertEqual(self.db.get(b"key"), b"v2")
        self.assertIsNone(self.db.get(b"removed"))
        self.reopen()
        self.assertEqual(self.db.get(b"key"), b"v2")
        self.assertIsNone(self.db.get(b"removed"))

    def test_orphan_sst_is_ignored_if_manifest_commit_fails(self) -> None:
        self.db.put(b"key", b"value")
        with patch("rocks_db.db.Manifest.commit", side_effect=OSError("injected manifest failure")):
            with self.assertRaisesRegex(RuntimeError, "background storage worker failed"):
                self.db.flush()

        self.assertGreaterEqual(len(list(self.path.glob("*.sst"))), 1)
        self.crash()
        self.db = DB(self.path, write_buffer_size=1)

        self.assertEqual(self.db.get(b"key"), b"value")
        self.assertEqual(self.db._sst_files, [])

    def test_old_wal_after_manifest_publish_recovers_without_duplicate_state(self) -> None:
        self.db.put(b"key", b"value")
        with patch("rocks_db.wal.WAL.rewrite_after", side_effect=OSError("injected rewrite failure")):
            with self.assertRaisesRegex(RuntimeError, "background storage worker failed"):
                self.db.flush()

        self.assertEqual(len(self.db._sst_files), 1)
        self.crash()
        self.db = DB(self.path, write_buffer_size=1)

        self.assertEqual(self.db.get(b"key"), b"value")
        self.assertEqual(self.db._last_sequence, 1)

    def test_sst_checksum_corruption_fails_open(self) -> None:
        self.db.put(b"key", b"value")
        self.db.flush()
        self.db.close()
        self.db = None  # type: ignore[assignment]
        sst_path = next(self.path.glob("*.sst"))
        with sst_path.open("r+b") as sst_file:
            sst_file.seek(-1, 2)
            byte = sst_file.read(1)
            sst_file.seek(-1, 2)
            sst_file.write(bytes([byte[0] ^ 1]))

        with self.assertRaisesRegex(ValueError, "SST checksum mismatch"):
            DB(self.path)

    def test_compaction_output_is_ignored_until_manifest_publish(self) -> None:
        self.db.put(b"a", b"old")
        self.db.flush()
        self.db.put(b"b", b"value")
        self.db.flush()
        live_files_before = len(self.db._sst_files)

        with patch("rocks_db.db.Manifest.commit", side_effect=OSError("injected compaction commit failure")):
            with self.assertRaisesRegex(RuntimeError, "background storage worker failed"):
                self.db.compact()

        self.crash()
        self.db = DB(self.path, write_buffer_size=1)

        self.assertEqual(len(self.db._sst_files), live_files_before)
        self.assertEqual(self.db.get(b"a"), b"old")
        self.assertEqual(self.db.get(b"b"), b"value")

    def test_database_directory_has_exclusive_process_lock(self) -> None:
        with self.assertRaisesRegex(RuntimeError, "already open"):
            DB(self.path)

    def test_wal_checkpoint_keeps_newer_unflushed_records(self) -> None:
        self.db.put(b"persisted", b"in-sst")
        self.db.flush()
        self.db.put(b"recent", b"in-wal")
        self.crash()
        self.db = DB(self.path, write_buffer_size=1)

        self.assertEqual(self.db.get(b"persisted"), b"in-sst")
        self.assertEqual(self.db.get(b"recent"), b"in-wal")
        self.assertEqual(self.db._last_sequence, 2)

    def test_concurrent_writers_are_serialized_and_recoverable(self) -> None:
        self.db.close()
        self.db = DB(self.path, write_buffer_size=512)

        def write_range(start: int) -> None:
            for number in range(start, start + 25):
                self.db.put(f"key-{number:03}".encode(), str(number).encode())

        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
            futures = [executor.submit(write_range, start) for start in (0, 25, 50, 75)]
            for future in futures:
                future.result(timeout=5)

        self.db.flush()
        self.assertEqual(self.db._last_sequence, 100)
        for number in range(100):
            self.assertEqual(
                self.db.get(f"key-{number:03}".encode()),
                str(number).encode(),
            )
        self.reopen()
        self.assertEqual(self.db._last_sequence, 100)
        self.assertEqual(self.db.get(b"key-099"), b"99")


if __name__ == "__main__":
    unittest.main()
