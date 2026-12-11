from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from src.ingestion.batch import ingest_file


class BatchIngestionTests(unittest.TestCase):
    def test_retry_is_idempotent_per_entity(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source = root / "snapshot.csv"
            source.write_text("id,value\n1,synthetic\n", encoding="utf-8")
            bronze = root / "bronze"

            first = ingest_file(source, bronze, "customers")
            retry = ingest_file(source, bronze, "customers")
            other_entity = ingest_file(source, bronze, "merchants")

            self.assertEqual(first["status"], "SUCCESS")
            self.assertEqual(retry["status"], "SKIPPED")
            self.assertEqual(other_entity["status"], "SUCCESS")
            self.assertEqual(other_entity["rows_written"], 1)


if __name__ == "__main__":
    unittest.main()
