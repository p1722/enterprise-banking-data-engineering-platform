from __future__ import annotations

import csv
import json
import tempfile
import unittest
from pathlib import Path

from scripts.build_dashboard_preview import build_dashboard
from scripts.run_local_pipeline import run_pipeline


class LocalPipelineTests(unittest.TestCase):
    def test_end_to_end_quarantines_bad_rows_and_is_retry_safe(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            data_root = Path(temp_dir) / "data"
            first = run_pipeline(
                data_root=data_root,
                seed=20261211,
                transactions=120,
                missing_rate=0.03,
                invalid_rate=0.03,
                duplicate_rate=0.05,
            )
            report = json.loads((data_root / "silver" / "quality_report.json").read_text(encoding="utf-8"))
            transaction_stats = report["entities"]["transactions"]
            self.assertGreater(transaction_stats["rejected_rows"], 0)
            self.assertGreater(transaction_stats["duplicate_rows"], 0)
            self.assertGreater(report["entities"]["payments"]["rejected_rows"], 0)
            self.assertTrue(all(stats["reconciliation_passed"] for stats in report["entities"].values()))
            with (data_root / "gold" / "fact_transactions.csv").open(encoding="utf-8", newline="") as handle:
                fact_count = sum(1 for _ in csv.DictReader(handle))
            self.assertEqual(fact_count, first["gold"]["fact_transactions"])
            self.assertEqual(fact_count, transaction_stats["silver_rows"])
            self.assertTrue((data_root / "quarantine" / "transactions_rejected.csv").is_file())
            self.assertTrue((data_root / "gold" / "performance.json").is_file())

            dashboard = Path(temp_dir) / "preview.html"
            dashboard_summary = build_dashboard(data_root, dashboard)
            self.assertEqual(dashboard_summary["transactions"], fact_count)
            self.assertIn("Synthetic portfolio dashboard", dashboard.read_text(encoding="utf-8"))

            second = run_pipeline(
                data_root=data_root,
                seed=20261211,
                transactions=120,
                missing_rate=0.03,
                invalid_rate=0.03,
                duplicate_rate=0.05,
            )
            self.assertEqual(second["bronze_rows_written"], 0)
            self.assertEqual(second["bronze_files_skipped"], 7)
            self.assertEqual(second["gold"]["fact_transactions"], fact_count)


if __name__ == "__main__":
    unittest.main()
