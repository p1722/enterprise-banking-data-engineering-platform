"""Configurable rule-based transaction alerts. Flags require human review."""

from __future__ import annotations

import tomllib
from collections import defaultdict, deque
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path

from src.quality.rules import parse_amount, parse_timestamp

DEFAULT_RULES = {
    "large_amount_threshold": 250000.0,
    "rapid_transaction_count": 5,
    "rapid_window_minutes": 10,
    "failed_transaction_count": 3,
    "failed_window_minutes": 30,
    "new_location_minimum_history": 2,
}


def load_rules(path: Path | None = None) -> dict[str, float | int]:
    if path is None or not path.exists():
        return dict(DEFAULT_RULES)
    with path.open("rb") as handle:
        configured = tomllib.load(handle).get("rules", {})
    return {**DEFAULT_RULES, **configured}


def flag_transactions(records, rules: dict[str, float | int]):
    """Yield review records for large, rapid, or repeatedly failed activity.

    Input should be ordered by transaction timestamp. The generator guarantees
    this order; callers processing other sources should sort or window first.
    """
    rules = {**DEFAULT_RULES, **rules}
    activity: dict[str, deque[tuple[datetime, str]]] = defaultdict(deque)
    failures: dict[str, deque[datetime]] = defaultdict(deque)
    locations: dict[str, set[str]] = defaultdict(set)
    previous_time: datetime | None = None

    for row in records:
        timestamp = parse_timestamp(row.get("transaction_timestamp", ""))
        if timestamp is None:
            continue
        if previous_time is not None and timestamp < previous_time:
            raise ValueError("Anomaly input must be sorted by transaction_timestamp")
        previous_time = timestamp
        customer_id = row.get("customer_id", "")
        reasons: list[tuple[str, str]] = []
        amount = parse_amount(row.get("transaction_amount", ""))
        if amount is not None and amount > Decimal(str(rules["large_amount_threshold"])):
            reasons.append(("LARGE_AMOUNT", f"Amount exceeds {rules['large_amount_threshold']}"))

        burst = activity[customer_id]
        rapid_cutoff = timestamp - timedelta(minutes=int(rules["rapid_window_minutes"]))
        while burst and burst[0][0] < rapid_cutoff:
            burst.popleft()
        burst.append((timestamp, row.get("transaction_id", "")))
        if len(burst) >= int(rules["rapid_transaction_count"]):
            reasons.append(("RAPID_ACTIVITY", f"At least {len(burst)} transactions in the configured time window"))

        failed = failures[customer_id]
        failure_cutoff = timestamp - timedelta(minutes=int(rules["failed_window_minutes"]))
        while failed and failed[0] < failure_cutoff:
            failed.popleft()
        if row.get("transaction_status") == "FAILED":
            failed.append(timestamp)
        if len(failed) >= int(rules["failed_transaction_count"]):
            reasons.append(("REPEATED_FAILURES", f"At least {len(failed)} failed transactions in the configured time window"))

        location = row.get("location", "").strip()
        customer_locations = locations[customer_id]
        if location and location not in customer_locations and len(customer_locations) >= int(rules["new_location_minimum_history"]):
            reasons.append(("NEW_LOCATION", f"First observed customer location after {len(customer_locations)} distinct prior location(s)"))
        if location:
            customer_locations.add(location)

        for rule_id, reason in reasons:
            yield {
                "transaction_id": row.get("transaction_id", ""),
                "customer_id": customer_id,
                "transaction_amount": row.get("transaction_amount", ""),
                "transaction_timestamp": row.get("transaction_timestamp", ""),
                "rule_id": rule_id,
                "reason": reason,
                "review_status": "REVIEW_REQUIRED",
            }
