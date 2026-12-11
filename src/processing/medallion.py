"""Run a streaming, dependency-free Bronze → Silver → Gold local pipeline."""

from __future__ import annotations

import argparse
import csv
import json
import os
import shutil
import sqlite3
import tempfile
from collections import Counter, defaultdict
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from itertools import chain
from pathlib import Path

from src.quality.anomaly import flag_transactions, load_rules
from src.quality.rules import parse_amount, parse_timestamp, validate_transaction

SCHEMAS = {
    "branches": ("branch_id", "branch_name", "branch_city", "branch_state", "branch_code"),
    "customers": ("customer_id", "customer_name", "date_of_birth", "gender", "email", "phone_number", "city", "state", "country", "registration_date", "customer_status"),
    "merchants": ("merchant_id", "merchant_name", "merchant_category", "merchant_location", "merchant_status"),
    "accounts": ("account_id", "customer_id", "account_type", "account_balance", "account_opening_date", "branch_id", "account_status"),
    "transactions": ("transaction_id", "customer_id", "account_id", "transaction_type", "transaction_amount", "transaction_currency", "transaction_timestamp", "transaction_status", "source_channel", "merchant_id", "location", "reference_number"),
    "payments": ("payment_id", "transaction_id", "payment_method", "payment_status", "payment_timestamp", "payment_reference"),
    "loans": ("loan_id", "customer_id", "loan_type", "loan_amount", "interest_rate", "loan_start_date", "loan_end_date", "loan_status"),
}
PRIMARY_KEYS = {"branches": "branch_id", "customers": "customer_id", "merchants": "merchant_id", "accounts": "account_id", "transactions": "transaction_id", "payments": "payment_id", "loans": "loan_id"}


def _bronze_records(bronze_root: Path, entity: str):
    source_dir = bronze_root / entity
    paths = sorted(path for suffix in ("*.jsonl", "*.txt") for path in source_dir.rglob(suffix)) if source_dir.exists() else ()
    for path in paths:
        with path.open("r", encoding="utf-8") as handle:
            for line in handle:
                if line.strip():
                    envelope = json.loads(line)
                    yield envelope.get("_record", {}), envelope.get("_metadata", {})


def _write_row(writer: csv.DictWriter, record: dict, fields: tuple[str, ...]) -> None:
    writer.writerow({field: record.get(field, "") for field in fields})


def _entity_errors(entity: str, record: dict[str, str], references: dict[str, set[str]]) -> list[str]:
    errors: list[str] = []
    required_fields = {
        "branches": ("branch_id", "branch_name", "branch_city", "branch_state", "branch_code"),
        "customers": ("customer_id", "customer_name", "date_of_birth", "country", "registration_date", "customer_status"),
        "merchants": ("merchant_id", "merchant_name", "merchant_category", "merchant_location", "merchant_status"),
        "accounts": ("account_id", "customer_id", "account_type", "account_balance", "account_opening_date", "branch_id", "account_status"),
        "transactions": ("transaction_id", "customer_id", "account_id", "transaction_type", "transaction_amount", "transaction_currency", "transaction_timestamp", "transaction_status", "source_channel", "reference_number"),
        "payments": ("payment_id", "transaction_id", "payment_method", "payment_status", "payment_timestamp", "payment_reference"),
        "loans": ("loan_id", "customer_id", "loan_type", "loan_amount", "interest_rate", "loan_start_date", "loan_end_date", "loan_status"),
    }
    for field in required_fields[entity]:
        if not record.get(field, "").strip():
            errors.append(f"missing_{field}")
    if record.get("_schema_mismatch"):
        errors.append("schema_mismatch")
    if entity == "transactions":
        errors.extend(validate_transaction(record))
        if record.get("customer_id") and record["customer_id"] not in references.get("customers", set()):
            errors.append("unknown_customer_id")
        if record.get("account_id") and record["account_id"] not in references.get("accounts", set()):
            errors.append("unknown_account_id")
        if record.get("merchant_id") and record["merchant_id"] not in references.get("merchants", set()):
            errors.append("unknown_merchant_id")
    elif entity == "accounts":
        if record.get("customer_id") and record["customer_id"] not in references.get("customers", set()):
            errors.append("unknown_customer_id")
        if record.get("branch_id") and record["branch_id"] not in references.get("branches", set()):
            errors.append("unknown_branch_id")
        try:
            if Decimal(record.get("account_balance", "")) < 0:
                errors.append("negative_account_balance")
        except InvalidOperation:
            if record.get("account_balance", ""):
                errors.append("invalid_account_balance")
        if record.get("account_opening_date"):
            try:
                date.fromisoformat(record["account_opening_date"])
            except ValueError:
                errors.append("invalid_account_opening_date")
        if record.get("account_status") not in {"ACTIVE", "FROZEN", "CLOSED"}:
            errors.append("invalid_account_status")
    elif entity == "payments":
        if record.get("transaction_id") and record["transaction_id"] not in references.get("transactions", set()):
            errors.append("unknown_transaction_id")
        if record.get("payment_status") not in {"SUCCESS", "FAILED", "PENDING"}:
            errors.append("invalid_payment_status")
        if record.get("payment_timestamp") and parse_timestamp(record["payment_timestamp"]) is None:
            errors.append("invalid_payment_timestamp")
    elif entity == "loans":
        if record.get("customer_id") and record["customer_id"] not in references.get("customers", set()):
            errors.append("unknown_customer_id")
        try:
            if Decimal(record.get("loan_amount", "")) <= 0:
                errors.append("invalid_loan_amount")
            if not 0 <= Decimal(record.get("interest_rate", "")) <= 100:
                errors.append("invalid_interest_rate")
        except InvalidOperation:
            errors.append("invalid_loan_numeric_field")
        for field in ("loan_start_date", "loan_end_date"):
            if record.get(field):
                try:
                    date.fromisoformat(record[field])
                except ValueError:
                    errors.append(f"invalid_{field}")
    elif entity == "customers":
        if record.get("customer_status") not in {"ACTIVE", "INACTIVE", "CLOSED"}:
            errors.append("invalid_customer_status")
        for field in ("date_of_birth", "registration_date"):
            if record.get(field):
                try:
                    date.fromisoformat(record[field])
                except ValueError:
                    errors.append(f"invalid_{field}")
    elif entity == "merchants" and record.get("merchant_status") not in {"ACTIVE", "INACTIVE"}:
        errors.append("invalid_merchant_status")
    return sorted(set(errors))


def _process_entity(entity: str, bronze_root: Path, silver_root: Path, quarantine_root: Path, references: dict[str, set[str]], report: dict, duplicate_alerts: list[dict]) -> set[str]:
    schema = SCHEMAS[entity]
    key = PRIMARY_KEYS[entity]
    silver_root.mkdir(parents=True, exist_ok=True)
    quarantine_root.mkdir(parents=True, exist_ok=True)
    silver_path = silver_root / f"{entity}.csv"
    reject_path = quarantine_root / f"{entity}_rejected.csv"
    seen: set[str] = set()
    valid_keys: set[str] = set()
    latest_records: dict[str, tuple[str, dict[str, str]]] = {}
    unkeyed_records: list[dict[str, str]] = []
    issue_counts: Counter[str] = Counter()
    input_count = accepted = rejected = duplicates = 0
    latest_ingested: str | None = None
    with silver_path.open("w", encoding="utf-8", newline="") as silver_handle, reject_path.open("w", encoding="utf-8", newline="") as reject_handle:
        writer = csv.DictWriter(silver_handle, fieldnames=schema, extrasaction="ignore")
        writer.writeheader()
        reject_writer = csv.DictWriter(reject_handle, fieldnames=(*schema, "validation_errors"), extrasaction="ignore")
        reject_writer.writeheader()
        for raw, metadata in _bronze_records(bronze_root, entity):
            input_count += 1
            ingested_at = metadata.get("ingested_at")
            if ingested_at and (latest_ingested is None or ingested_at > latest_ingested):
                latest_ingested = ingested_at
            record = {field: "" if raw.get(field) is None else str(raw.get(field, "")) for field in schema}
            if set(raw) != set(schema):
                record["_schema_mismatch"] = True
            record_key = record.get(key, "")
            if entity != "transactions":
                if not record_key:
                    unkeyed_records.append(record)
                else:
                    previous = latest_records.get(record_key)
                    if previous is None or metadata.get("ingested_at", "") >= previous[0]:
                        latest_records[record_key] = (metadata.get("ingested_at", ""), record)
                continue

            errors = _entity_errors(entity, record, references)
            if record_key and record_key in seen:
                duplicates += 1
                issue_counts["duplicate_primary_key"] += 1
                duplicate_alerts.append({
                    "transaction_id": record_key,
                    "customer_id": record.get("customer_id", ""),
                    "transaction_amount": record.get("transaction_amount", ""),
                    "transaction_timestamp": record.get("transaction_timestamp", ""),
                    "rule_id": "DUPLICATE_TRANSACTION_ID",
                    "reason": "Repeated transaction identifier observed during processing",
                    "review_status": "REVIEW_REQUIRED",
                })
                continue
            if record_key:
                seen.add(record_key)
            if errors:
                rejected += 1
                issue_counts.update(errors)
                _write_row(reject_writer, {**record, "validation_errors": "|".join(errors)}, (*schema, "validation_errors"))
                continue
            accepted += 1
            valid_keys.add(record_key)
            _write_row(writer, record, schema)

        if entity != "transactions":
            duplicates = max(0, input_count - len(latest_records) - len(unkeyed_records))
            if duplicates:
                issue_counts["superseded_snapshot_rows"] += duplicates
            candidates = [row for _, row in latest_records.values()]
            candidates.extend(unkeyed_records)
            for record in candidates:
                errors = _entity_errors(entity, record, references)
                if errors:
                    rejected += 1
                    issue_counts.update(errors)
                    _write_row(reject_writer, {**record, "validation_errors": "|".join(errors)}, (*schema, "validation_errors"))
                    continue
                accepted += 1
                seen.add(record[key])
                _write_row(writer, record, schema)
    report[entity] = {
        "bronze_rows": input_count,
        "silver_rows": accepted,
        "rejected_rows": rejected,
        "duplicate_rows": duplicates,
        "quality_issues": dict(issue_counts),
        "latest_ingested_at": latest_ingested,
        "reconciliation_passed": input_count == accepted + rejected + duplicates,
    }
    return valid_keys if entity == "transactions" else seen


def _read_csv(path: Path):
    if not path.exists():
        return
    with path.open("r", encoding="utf-8", newline="") as handle:
        yield from csv.DictReader(handle)


def _sorted_transactions(path: Path, temp_root: Path):
    """External-sort event rows by UTC event time with SQLite and bounded RAM."""
    temp_root.mkdir(parents=True, exist_ok=True)
    descriptor, db_name = tempfile.mkstemp(prefix="anomaly-sort-", suffix=".sqlite", dir=temp_root)
    os.close(descriptor)
    connection = sqlite3.connect(db_name)
    try:
        connection.execute("CREATE TABLE events (event_time TEXT NOT NULL, transaction_id TEXT NOT NULL, payload TEXT NOT NULL)")
        batch = []
        for row in _read_csv(path):
            event_time = parse_timestamp(row.get("transaction_timestamp", ""))
            if event_time is None:
                continue
            if event_time.tzinfo is None:
                event_time = event_time.replace(tzinfo=UTC)
            event_utc = event_time.astimezone(UTC).isoformat(timespec="microseconds")
            batch.append((event_utc, row.get("transaction_id", ""), json.dumps(row, separators=(",", ":"))))
            if len(batch) >= 5000:
                connection.executemany("INSERT INTO events VALUES (?, ?, ?)", batch)
                connection.commit()
                batch.clear()
        if batch:
            connection.executemany("INSERT INTO events VALUES (?, ?, ?)", batch)
            connection.commit()
        connection.execute("CREATE INDEX events_order ON events(event_time, transaction_id)")
        connection.commit()
        for (payload,) in connection.execute("SELECT payload FROM events ORDER BY event_time, transaction_id"):
            yield json.loads(payload)
    finally:
        connection.close()
        Path(db_name).unlink(missing_ok=True)


def _write_csv(path: Path, fieldnames: tuple[str, ...], rows) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow(row)
            count += 1
    return count


def _build_gold(silver_root: Path, gold_root: Path, anomaly_path: Path, duplicate_alerts: list[dict], rules_path: Path) -> dict:
    gold_root.mkdir(parents=True, exist_ok=True)
    for entity, dimension in (("customers", "dim_customer"), ("accounts", "dim_account"), ("branches", "dim_branch"), ("merchants", "dim_merchant")):
        source = silver_root / f"{entity}.csv"
        if source.exists():
            shutil.copyfile(source, gold_root / f"{dimension}.csv")

    account_branch = {row["account_id"]: row["branch_id"] for row in _read_csv(silver_root / "accounts.csv")}
    daily: dict[str, dict] = defaultdict(lambda: {"transaction_count": 0, "successful_count": 0, "failed_count": 0, "total_amount": Decimal(0)})
    monthly: dict[str, dict] = defaultdict(lambda: {"transaction_count": 0, "successful_count": 0, "failed_count": 0, "total_amount": Decimal(0)})
    channels: dict[str, dict] = defaultdict(lambda: {"transaction_count": 0, "successful_count": 0, "failed_count": 0, "total_amount": Decimal(0)})
    branches: dict[str, dict] = defaultdict(lambda: {"transaction_count": 0, "successful_count": 0, "failed_count": 0, "total_amount": Decimal(0)})
    dates: set[str] = set()
    payment_methods: set[str] = set()
    def fact_rows():
        for row in _read_csv(silver_root / "transactions.csv"):
            tx_dt = parse_timestamp(row["transaction_timestamp"])
            if tx_dt is None:
                continue
            date_key = tx_dt.strftime("%Y%m%d")
            dates.add(date_key)
            amount = parse_amount(row["transaction_amount"]) or Decimal(0)
            success = row["transaction_status"] == "SUCCESS"
            failed = row["transaction_status"] == "FAILED"
            for aggregate, key in ((daily, tx_dt.date().isoformat()), (monthly, tx_dt.strftime("%Y-%m")), (channels, row["source_channel"])):
                bucket = aggregate[key]
                bucket["transaction_count"] += 1
                bucket["successful_count"] += int(success)
                bucket["failed_count"] += int(failed)
                bucket["total_amount"] += amount
            branch_id = account_branch.get(row["account_id"], "")
            branch_bucket = branches[branch_id]
            branch_bucket["transaction_count"] += 1
            branch_bucket["successful_count"] += int(success)
            branch_bucket["failed_count"] += int(failed)
            branch_bucket["total_amount"] += amount
            yield {**row, "date_key": date_key, "branch_id": branch_id}

    fact_fields = (*SCHEMAS["transactions"], "date_key", "branch_id")
    fact_count = _write_csv(gold_root / "fact_transactions.csv", fact_fields, fact_rows())

    def payment_fact_rows():
        for row in _read_csv(silver_root / "payments.csv"):
            payment_time = parse_timestamp(row["payment_timestamp"])
            if payment_time is None:
                continue
            dates.add(payment_time.strftime("%Y%m%d"))
            payment_methods.add(row["payment_method"])
            yield {**row, "date_key": payment_time.strftime("%Y%m%d")}

    payment_fact_count = _write_csv(gold_root / "fact_payments.csv", (*SCHEMAS["payments"], "date_key"), payment_fact_rows())

    def loan_fact_rows():
        for row in _read_csv(silver_root / "loans.csv"):
            try:
                loan_date = date.fromisoformat(row["loan_start_date"])
            except ValueError:
                continue
            dates.add(loan_date.strftime("%Y%m%d"))
            yield {**row, "date_key": loan_date.strftime("%Y%m%d")}

    loan_fact_count = _write_csv(gold_root / "fact_loans.csv", (*SCHEMAS["loans"], "date_key"), loan_fact_rows())
    def date_rows():
        for key in sorted(dates):
            full_date = date.fromisoformat(f"{key[:4]}-{key[4:6]}-{key[6:]}")
            yield {
                "date_key": int(key),
                "full_date": full_date.isoformat(),
                "year": full_date.year,
                "quarter": (full_date.month - 1) // 3 + 1,
                "month": full_date.month,
                "month_name": full_date.strftime("%B"),
                "day": full_date.day,
                "day_of_week": full_date.isoweekday(),
                "is_weekend": full_date.isoweekday() >= 6,
            }
    _write_csv(gold_root / "dim_date.csv", ("date_key", "full_date", "year", "quarter", "month", "month_name", "day", "day_of_week", "is_weekend"), date_rows())
    _write_csv(gold_root / "dim_payment_method.csv", ("payment_method",), ({"payment_method": method} for method in sorted(payment_methods)))

    def aggregate_rows(source, key_name):
        for key, values in sorted(source.items()):
            count = values["transaction_count"]
            yield {
                key_name: key,
                "transaction_count": count,
                "successful_count": values["successful_count"],
                "failed_count": values.get("failed_count", 0),
                "total_amount": f"{values['total_amount']:.2f}",
                "average_amount": f"{values['total_amount'] / count:.2f}" if count else "0.00",
                "success_rate_pct": f"{100 * values['successful_count'] / count:.2f}" if count else "0.00",
            }

    _write_csv(gold_root / "daily_metrics.csv", ("transaction_date", "transaction_count", "successful_count", "failed_count", "total_amount", "average_amount", "success_rate_pct"), aggregate_rows(daily, "transaction_date"))
    _write_csv(gold_root / "monthly_metrics.csv", ("transaction_month", "transaction_count", "successful_count", "failed_count", "total_amount", "average_amount", "success_rate_pct"), aggregate_rows(monthly, "transaction_month"))
    _write_csv(gold_root / "channel_metrics.csv", ("source_channel", "transaction_count", "successful_count", "failed_count", "total_amount", "average_amount", "success_rate_pct"), aggregate_rows(channels, "source_channel"))
    _write_csv(gold_root / "branch_metrics.csv", ("branch_id", "transaction_count", "successful_count", "failed_count", "total_amount", "average_amount", "success_rate_pct"), aggregate_rows(branches, "branch_id"))

    loan_metrics: dict[str, dict] = defaultdict(lambda: {"loan_count": 0, "loan_amount": Decimal(0)})
    for loan in _read_csv(silver_root / "loans.csv"):
        bucket = loan_metrics[loan["loan_status"]]
        bucket["loan_count"] += 1
        bucket["loan_amount"] += Decimal(loan["loan_amount"])
    loan_rows = ({"loan_status": status, "loan_count": values["loan_count"], "total_loan_amount": f"{values['loan_amount']:.2f}"} for status, values in sorted(loan_metrics.items()))
    _write_csv(gold_root / "loan_metrics.csv", ("loan_status", "loan_count", "total_loan_amount"), loan_rows)

    anomaly_count = _write_csv(
        anomaly_path,
        ("transaction_id", "customer_id", "transaction_amount", "transaction_timestamp", "rule_id", "reason", "review_status"),
        chain(flag_transactions(_sorted_transactions(silver_root / "transactions.csv", silver_root / ".tmp"), load_rules(rules_path)), duplicate_alerts),
    )
    return {"fact_transactions": fact_count, "fact_payments": payment_fact_count, "fact_loans": loan_fact_count, "daily_buckets": len(daily), "monthly_buckets": len(monthly), "anomaly_flags": anomaly_count, "loan_status_buckets": len(loan_metrics)}


def process_medallion(data_root: Path = Path("data"), rules_path: Path = Path("config/anomaly_rules.toml")) -> dict:
    bronze_root = data_root / "bronze"
    silver_root = data_root / "silver"
    quarantine_root = data_root / "quarantine"
    gold_root = data_root / "gold"
    report: dict = {
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "layers": {"bronze": str(bronze_root), "silver": str(silver_root), "gold": str(gold_root), "quarantine": str(quarantine_root)},
        "entities": {},
    }
    references: dict[str, set[str]] = {}
    duplicate_alerts: list[dict] = []
    order = ("branches", "customers", "merchants", "accounts", "transactions", "payments", "loans")
    for entity in order:
        references[entity] = _process_entity(entity, bronze_root, silver_root, quarantine_root, references, report["entities"], duplicate_alerts)
    gold_report = _build_gold(silver_root, gold_root, gold_root / "anomaly_flags.csv", duplicate_alerts, rules_path)
    report["gold"] = gold_report
    report_path = silver_root / "quality_report.json"
    report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path, default=Path("data"))
    parser.add_argument("--rules", type=Path, default=Path("config/anomaly_rules.toml"))
    args = parser.parse_args()
    report = process_medallion(args.data_root, args.rules)
    for entity, stats in report["entities"].items():
        print(f"{entity:14} bronze={stats['bronze_rows']:>7,} silver={stats['silver_rows']:>7,} rejected={stats['rejected_rows']:>6,} duplicates={stats['duplicate_rows']:>6,}")
    print(f"Gold outputs: {json.dumps(report['gold'], sort_keys=True)}")
    print(f"Quality report: {(args.data_root / 'silver' / 'quality_report.json').resolve()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
