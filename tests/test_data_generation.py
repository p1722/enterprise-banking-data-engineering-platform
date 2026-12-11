from __future__ import annotations

import csv
import tempfile
import unittest
from datetime import date
from pathlib import Path

from src.data_generation.generator import GenerationConfig, generate_dataset


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


class SyntheticGenerationTests(unittest.TestCase):
    def test_relationships_and_dates_are_consistent(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output = Path(temp_dir)
            generate_dataset(
                GenerationConfig(customers=12, accounts=24, merchants=8, branches=4, transactions=40, loans=16, seed=12),
                output,
            )
            customers = read_csv(output / "customers.csv")
            accounts = read_csv(output / "accounts.csv")
            transactions = read_csv(output / "transactions.csv")
            loans = read_csv(output / "loans.csv")
            registration = {row["customer_id"]: date.fromisoformat(row["registration_date"]) for row in customers}
            account_customers = {row["account_id"]: row["customer_id"] for row in accounts}

            self.assertTrue(all(date.fromisoformat(row["account_opening_date"]) >= registration[row["customer_id"]] for row in accounts))
            self.assertTrue(all(row["customer_id"] == account_customers[row["account_id"]] for row in transactions))
            self.assertTrue(all(date.fromisoformat(row["loan_start_date"]) >= registration[row["customer_id"]] for row in loans))


if __name__ == "__main__":
    unittest.main()
