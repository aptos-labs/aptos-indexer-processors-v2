import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import export
import verify


FIRST = export.FIRST_VERSION


def row(index):
    return dict(transaction_version=FIRST + index // 3, write_set_change_index=index % 3,
                object_address=f"0x{index:x}", owner_address="0x1", state_key_hash="0x2",
                guid_creation_num="18446744073709551616", allow_ungated_transfer=False,
                is_deleted=bool(index % 2), inserted_at="2026-12-01 00:00:00.000001",
                untransferrable=None)


class ExportTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.store = export.LocalStore(Path(tmp.name))
        self.rows = [row(i) for i in range(9)]
        self.enterContext(patch.object(export, "PAGE_ROWS", 2))
        self.enterContext(contextlib.redirect_stdout(io.StringIO()))

    def fetch(self, start, end, after, limit, deadline):
        return [r for r in self.rows if start <= r["transaction_version"] <= end
                and (after is None or export.key(r) > after)][:limit]

    def count_source(self, start, end, deadline):
        return sum(start <= r["transaction_version"] <= end for r in self.rows)

    def run_export(self):
        return export.run(self.store, FIRST, FIRST + 3, self.fetch, self.count_source)

    def archive_batch(self):
        deadline = export.time.time() + 30
        export.publish(self.store, "archive.json", export.json_bytes(export.ARCHIVE), deadline)
        return export.BatchStore(self.store, FIRST, FIRST + 3, "fixture")

    def test_orphan_recovery_keeps_all_keys_and_is_idempotent(self):
        original = self.store.create

        def interrupt(name, data, deadline):
            if name == "page-000001.json":
                raise InterruptedError("fixture fault before checkpoint")
            original(name, data, deadline)

        with patch.object(self.store, "create", interrupt):
            with self.assertRaises(InterruptedError):
                self.run_export()
        orphan = self.store.root / "page-000001.parquet"
        before = orphan.stat()
        result = self.run_export()
        self.assertEqual(result["rows"], len(self.rows))
        self.assertEqual(result["reason"], "range_complete")
        self.assertEqual(orphan.stat().st_ino, before.st_ino)
        restored = [r for path in sorted(self.store.root.glob("*.parquet"))
                    for r in export.pq.read_table(path).to_pylist()]
        self.assertEqual(restored, self.rows)
        with patch.object(self, "fetch", side_effect=AssertionError("already complete")):
            self.assertEqual(self.run_export(), result)

    def test_checkpoint_cannot_skip_missing_page(self):
        self.run_export()
        (self.store.root / "page-000001.parquet").unlink()
        with self.assertRaisesRegex(ValueError, "checkpoint references missing"):
            self.run_export()

    def test_caps_are_not_exceeded(self):
        with patch.object(export, "MAX_ROWS", 3):
            result = self.run_export()
        self.assertEqual((result["reason"], result["rows"], result["last"]),
                         ("row_limit", 3, [FIRST, 2]))

    def test_discards_page_that_exceeds_remaining_bytes(self):
        with patch.object(export, "MAX_BYTES", 10):
            result = self.run_export()
        self.assertEqual((result["reason"], result["rows"], result["parquet_bytes"]),
                         ("byte_limit", 0, 0))
        self.assertEqual(list(self.store.root.glob("*.parquet")), [])

    def test_first_deadline_survives_restart(self):
        with patch.object(export.time, "time", return_value=100), patch.object(export, "MAX_SECONDS", 10):
            with patch.object(self, "fetch", side_effect=InterruptedError):
                with self.assertRaises(InterruptedError):
                    self.run_export()
            metadata = json.loads((self.store.root / "run.json").read_text())
            self.assertEqual(metadata["deadline"], 110)
            with patch.object(export.time, "time", return_value=111):
                with self.assertRaises(TimeoutError):
                    self.run_export()

    def test_complete_result_requires_independent_source_count(self):
        with patch.object(self, "count_source", return_value=10):
            with self.assertRaisesRegex(ValueError, "row count does not match"):
                self.run_export()
        self.assertFalse((self.store.root / "result.json").exists())
        self.assertEqual(self.run_export()["source_rows"], len(self.rows))

    def test_verify_restore_publishes_only_complete_verified_rows(self):
        batch = self.archive_batch()
        result = export.run(batch, FIRST, FIRST + 3, self.fetch, self.count_source)
        target = self.store.root / "restore.jsonl"
        self.assertEqual(verify.verify_to_file(self.store, batch, FIRST, FIRST + 3, target), result)
        self.assertEqual([json.loads(line) for line in target.read_text().splitlines()], self.rows)
        checkpoint = self.store.root / batch.prefix / "page-000004.json"
        decoded = json.loads(checkpoint.read_text())
        checkpoint.write_bytes(export.json_bytes(dict(decoded, sha256="bad")))
        rejected = self.store.root / "rejected.jsonl"
        with self.assertRaisesRegex(ValueError, "checkpoint does not match"):
            verify.verify_to_file(self.store, batch, FIRST, FIRST + 3, rejected)
        self.assertFalse(rejected.exists())

    def test_verify_rejects_capped_batch(self):
        batch = self.archive_batch()
        with patch.object(export, "MAX_ROWS", 3):
            export.run(batch, FIRST, FIRST + 3, self.fetch, self.count_source)
        with self.assertRaisesRegex(ValueError, "not a complete archive range"):
            verify.verify(self.store, batch, FIRST, FIRST + 3)

    def test_rejects_primary_or_promotion_during_query(self):
        for output in ("f\n", "t\nf\n"):
            with self.subTest(output=output), patch.object(
                export.subprocess, "run", return_value=export.subprocess.CompletedProcess([], 0, output),
            ):
                with self.assertRaisesRegex(ValueError, "expected a PostgreSQL read replica"):
                    export.fetch_rows(FIRST, FIRST, None, 2, export.time.time() + 30)


if __name__ == "__main__":
    unittest.main()
