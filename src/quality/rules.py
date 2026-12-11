"""Shared data quality rules for synthetic banking transaction records."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal, InvalidOperation

VALID_STATUSES = {"SUCCESS", "FAILED", "PENDING"}
VALID_TYPES = {"PAYMENT", "WITHDRAWAL", "TRANSFER", "LOAN_PAYMENT"}
REQUIRED_TRANSACTION_FIELDS = (
    "transaction_id",
    "customer_id",
    "account_id",
    "transaction_type",
    "transaction_amount",
    "transaction_currency",
    "transaction_timestamp",
    "transaction_status",
    "source_channel",
    "reference_number",
)


def parse_timestamp(value: str) -> datetime | None:
    try:
        return datetime.fromisoformat(value)
    except (ValueError, AttributeError):
        return None


def parse_amount(value: str) -> Decimal | None:
    try:
        amount = Decimal(value)
    except (InvalidOperation, TypeError, ValueError):
        return None
    return amount if amount.is_finite() else None


def validate_transaction(record: dict[str, str]) -> list[str]:
    """Return every row-level issue; an empty list means the row passed."""
    errors = [f"missing_{field}" for field in REQUIRED_TRANSACTION_FIELDS if not record.get(field, "").strip()]
    amount = parse_amount(record.get("transaction_amount", ""))
    if amount is None:
        errors.append("invalid_amount")
    elif amount <= 0:
        errors.append("amount_not_positive")
    if record.get("transaction_status") not in VALID_STATUSES:
        errors.append("invalid_transaction_status")
    if record.get("transaction_type") not in VALID_TYPES:
        errors.append("invalid_transaction_type")
    if record.get("transaction_currency") and len(record["transaction_currency"]) != 3:
        errors.append("invalid_currency_code")
    if parse_timestamp(record.get("transaction_timestamp", "")) is None:
        errors.append("invalid_transaction_timestamp")
    return errors
