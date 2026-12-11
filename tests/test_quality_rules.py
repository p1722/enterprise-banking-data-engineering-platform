from __future__ import annotations

import unittest

from src.quality.anomaly import flag_transactions
from src.quality.rules import validate_transaction


def transaction(index: int, *, amount: str = "25.00", status: str = "SUCCESS", timestamp: str | None = None) -> dict[str, str]:
    return {
        "transaction_id": f"TXN{index:04d}",
        "customer_id": "CUS00000001",
        "account_id": "ACC00000001",
        "transaction_type": "PAYMENT",
        "transaction_amount": amount,
        "transaction_currency": "INR",
        "transaction_timestamp": timestamp or f"2025-01-01T00:{index:02d}:00+00:00",
        "transaction_status": status,
        "source_channel": "UPI",
        "merchant_id": "MER00000001",
        "location": "Mumbai, Maharashtra",
        "reference_number": f"REF{index:06d}",
    }


class QualityRuleTests(unittest.TestCase):
    def test_valid_transaction_passes(self):
        self.assertEqual(validate_transaction(transaction(1)), [])

    def test_invalid_amount_and_status_are_reported(self):
        row = transaction(1, amount="-0.50", status="UNKNOWN")
        errors = validate_transaction(row)
        self.assertIn("amount_not_positive", errors)
        self.assertIn("invalid_transaction_status", errors)

    def test_missing_value_is_reported(self):
        row = transaction(1, amount="")
        errors = validate_transaction(row)
        self.assertIn("missing_transaction_amount", errors)
        self.assertIn("invalid_amount", errors)

    def test_anomaly_rules_emit_review_signals(self):
        rows = [transaction(1, amount="200.00", status="FAILED"), transaction(2, status="FAILED"), transaction(3, status="FAILED")]
        rules = {
            "large_amount_threshold": 100.0,
            "rapid_transaction_count": 3,
            "rapid_window_minutes": 10,
            "failed_transaction_count": 3,
            "failed_window_minutes": 30,
        }
        flags = list(flag_transactions(rows, rules))
        rule_ids = {row["rule_id"] for row in flags}
        self.assertEqual(rule_ids, {"LARGE_AMOUNT", "RAPID_ACTIVITY", "REPEATED_FAILURES"})
        self.assertTrue(all(row["review_status"] == "REVIEW_REQUIRED" for row in flags))

    def test_new_customer_location_is_a_review_signal(self):
        rows = [
            {**transaction(1), "location": "Mumbai"},
            {**transaction(2), "location": "Pune"},
            {**transaction(3), "location": "Delhi"},
        ]
        rules = {
            "large_amount_threshold": 100000.0,
            "rapid_transaction_count": 99,
            "rapid_window_minutes": 10,
            "failed_transaction_count": 99,
            "failed_window_minutes": 30,
            "new_location_minimum_history": 2,
        }
        flags = list(flag_transactions(rows, rules))
        self.assertEqual([row["rule_id"] for row in flags], ["NEW_LOCATION"])
        self.assertEqual(flags[0]["transaction_id"], "TXN0003")


if __name__ == "__main__":
    unittest.main()
