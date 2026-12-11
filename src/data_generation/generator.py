"""Generate linked, entirely synthetic banking reference and transaction data."""

from __future__ import annotations

import argparse
import csv
import json
import random
import string
from collections.abc import Iterable, Mapping
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

FIRST_NAMES = (
    "Aarav", "Aditi", "Arjun", "Diya", "Ishaan", "Kavya", "Meera", "Neel",
    "Riya", "Sana", "Vihaan", "Zoya", "Anaya", "Dev", "Ira", "Kabir",
)
LAST_NAMES = (
    "Shah", "Patel", "Rao", "Mehta", "Nair", "Iyer", "Khan", "Das",
    "Kapoor", "Joshi", "Reddy", "Singh", "Menon", "Bose", "Gupta", "Pillai",
)
LOCATIONS = (
    ("Mumbai", "Maharashtra"), ("Pune", "Maharashtra"), ("Bengaluru", "Karnataka"),
    ("Chennai", "Tamil Nadu"), ("Hyderabad", "Telangana"), ("Delhi", "Delhi"),
    ("Kolkata", "West Bengal"), ("Jaipur", "Rajasthan"), ("Kochi", "Kerala"),
    ("Ahmedabad", "Gujarat"),
)
MERCHANT_CATEGORIES = ("Grocery", "Travel", "Dining", "Utilities", "Retail", "Fuel", "Health")
CHANNELS = ("UPI", "DEBIT_CARD", "CREDIT_CARD", "ATM", "BANK_TRANSFER", "INTERNET_BANKING")
TRANSACTION_TYPES = ("PAYMENT", "WITHDRAWAL", "TRANSFER", "LOAN_PAYMENT")
STATUSES = ("SUCCESS", "FAILED", "PENDING")
PAYMENT_METHODS = ("UPI", "DEBIT_CARD", "CREDIT_CARD", "ATM", "BANK_TRANSFER", "NET_BANKING")


@dataclass(frozen=True)
class GenerationConfig:
    customers: int = 100
    accounts: int = 200
    merchants: int = 50
    transactions: int = 1_000
    branches: int = 20
    loans: int = 50
    seed: int = 42
    missing_rate: float = 0.0
    invalid_rate: float = 0.0
    duplicate_rate: float = 0.0
    output_format: str = "csv"

    def validate(self) -> None:
        for name in ("customers", "accounts", "merchants", "branches"):
            if getattr(self, name) < 1:
                raise ValueError(f"{name} must be at least 1")
        for name in ("transactions", "loans"):
            if getattr(self, name) < 0:
                raise ValueError(f"{name} cannot be negative")
        for name in ("missing_rate", "invalid_rate", "duplicate_rate"):
            if not 0 <= getattr(self, name) <= 1:
                raise ValueError(f"{name} must be between 0 and 1")
        if self.output_format not in {"csv", "jsonl", "both"}:
            raise ValueError("output_format must be csv, jsonl, or both")


def _write_rows(path: Path, rows: Iterable[Mapping[str, object]], output_format: str) -> int:
    """Write rows incrementally so million-row transaction runs stay memory-bounded."""
    iterator = iter(rows)
    try:
        first = next(iterator)
    except StopIteration:
        return 0
    fieldnames = list(first.keys())
    formats = ("csv", "jsonl") if output_format == "both" else (output_format,)
    count = 0
    handles = []
    writers = []
    try:
        for fmt in formats:
            target = path.with_suffix(".csv" if fmt == "csv" else ".jsonl")
            handle = target.open("w", encoding="utf-8", newline="")
            handles.append(handle)
            writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore") if fmt == "csv" else None
            if writer:
                writer.writeheader()
            writers.append((fmt, writer, handle))
        for row in _chain_first(first, iterator):
            for fmt, writer, handle in writers:
                if fmt == "csv":
                    writer.writerow(row)
                else:
                    handle.write(json.dumps(row, separators=(",", ":"), ensure_ascii=False) + "\n")
            count += 1
    finally:
        for handle in handles:
            handle.close()
    return count


def _chain_first(first: Mapping[str, object], rest: Iterable[Mapping[str, object]]):
    yield first
    yield from rest


def _identifiers(prefix: str, count: int) -> list[str]:
    return [f"{prefix}{i:08d}" for i in range(1, count + 1)]


def _registration_date(customer_index: int) -> date:
    """Give every synthetic customer a stable registration date from 2010–2023."""
    return date(2010 + customer_index % 14, customer_index * 7 % 12 + 1, customer_index * 11 % 27 + 1)


def _customer_rows(config: GenerationConfig, rng: random.Random):
    customers = _identifiers("CUS", config.customers)
    for index, customer_id in enumerate(customers):
        city, state = LOCATIONS[index % len(LOCATIONS)]
        name = f"{FIRST_NAMES[index % len(FIRST_NAMES)]} {LAST_NAMES[(index // len(FIRST_NAMES)) % len(LAST_NAMES)]}"
        email = f"customer{index + 1}@example.invalid"
        registered = _registration_date(index)
        if rng.random() < config.missing_rate:
            email = ""
        yield {
            "customer_id": customer_id,
            "customer_name": name,
            "date_of_birth": f"{rng.randint(1960, min(2004, registered.year - 18))}-{rng.randint(1, 12):02d}-{rng.randint(1, 27):02d}",
            "gender": rng.choice(("F", "M", "X", "UNSPECIFIED")),
            "email": email,
            "phone_number": f"+910000{index + 1:06d}",
            "city": city,
            "state": state,
            "country": "India",
            "registration_date": registered.isoformat(),
            "customer_status": rng.choice(("ACTIVE", "ACTIVE", "ACTIVE", "INACTIVE")),
        }


def _branch_rows(config: GenerationConfig):
    for index, branch_id in enumerate(_identifiers("BR", config.branches)):
        city, state = LOCATIONS[index % len(LOCATIONS)]
        yield {
            "branch_id": branch_id,
            "branch_name": f"{city} Central Branch {index + 1}",
            "branch_city": city,
            "branch_state": state,
            "branch_code": f"B{index + 1:05d}",
        }


def _merchant_rows(config: GenerationConfig, rng: random.Random):
    for index, merchant_id in enumerate(_identifiers("MER", config.merchants)):
        city, state = rng.choice(LOCATIONS)
        yield {
            "merchant_id": merchant_id,
            "merchant_name": f"Synthetic Merchant {index + 1:06d}",
            "merchant_category": rng.choice(MERCHANT_CATEGORIES),
            "merchant_location": f"{city}, {state}",
            "merchant_status": "ACTIVE" if rng.random() > 0.03 else "INACTIVE",
        }


def _account_rows(config: GenerationConfig, rng: random.Random):
    customers = _identifiers("CUS", config.customers)
    branches = _identifiers("BR", config.branches)
    accounts = _identifiers("ACC", config.accounts)
    account_customers: dict[str, str] = {}
    def rows():
        for index, account_id in enumerate(accounts):
            customer_id = customers[index % len(customers)]
            account_customers[account_id] = customer_id
            registered = _registration_date(index % len(customers))
            opened = registered + timedelta(days=rng.randint(0, (date(2025, 12, 31) - registered).days))
            yield {
                "account_id": account_id,
                "customer_id": customer_id,
                "account_type": rng.choice(("SAVINGS", "SAVINGS", "CURRENT", "SALARY")),
                "account_balance": f"{rng.uniform(500, 2_000_000):.2f}",
                "account_opening_date": opened.isoformat(),
                "branch_id": branches[index % len(branches)],
                "account_status": rng.choice(("ACTIVE", "ACTIVE", "FROZEN", "CLOSED")),
            }
    return accounts, account_customers, rows()


def _transaction_rows(config: GenerationConfig, rng: random.Random, accounts: list[str], account_customers: dict[str, str]):
    merchants = _identifiers("MER", config.merchants)
    start = datetime(2024, 1, 1, tzinfo=UTC)
    span_seconds = 2 * 365 * 24 * 60 * 60
    total = max(1, config.transactions)
    for index in range(config.transactions):
        account_id = rng.choice(accounts)
        customer_id = account_customers[account_id]
        channel = rng.choice(CHANNELS)
        tx_type = "WITHDRAWAL" if channel == "ATM" else rng.choice(TRANSACTION_TYPES)
        seconds = int(index * span_seconds / total)
        timestamp = start + timedelta(seconds=seconds)
        amount = min(rng.lognormvariate(5.0, 1.15), 1_500_000)
        status = rng.choices(STATUSES, weights=(0.91, 0.07, 0.02), k=1)[0]
        location, state = rng.choice(LOCATIONS)
        record = {
            "transaction_id": f"TXN{config.seed:06d}{index + 1:010d}",
            "customer_id": customer_id,
            "account_id": account_id,
            "transaction_type": tx_type,
            "transaction_amount": f"{amount:.2f}",
            "transaction_currency": "INR",
            "transaction_timestamp": timestamp.isoformat(timespec="seconds"),
            "transaction_status": status,
            "source_channel": channel,
            "merchant_id": "" if channel == "ATM" else rng.choice(merchants),
            "location": f"{location}, {state}",
            "reference_number": "REF" + "".join(rng.choices(string.digits, k=12)),
        }
        if rng.random() < config.missing_rate:
            record["transaction_amount"] = ""
        if rng.random() < config.invalid_rate:
            issue = rng.choice(("negative", "status", "reference"))
            if issue == "negative":
                record["transaction_amount"] = "-25.00"
            elif issue == "status":
                record["transaction_status"] = "UNKNOWN"
            else:
                record["account_id"] = "ACC_INVALID"
        yield record
        if rng.random() < config.duplicate_rate:
            yield dict(record)


def _payment_rows(config: GenerationConfig, rng: random.Random, transaction_path: Path):
    if config.transactions == 0:
        return
    methods = {
        "UPI": "UPI",
        "DEBIT_CARD": "DEBIT_CARD",
        "CREDIT_CARD": "CREDIT_CARD",
        "ATM": "ATM",
        "BANK_TRANSFER": "BANK_TRANSFER",
        "INTERNET_BANKING": "NET_BANKING",
    }
    transaction_file = transaction_path.with_suffix(".jsonl" if config.output_format == "jsonl" else ".csv")
    if transaction_file.suffix == ".csv":
        with transaction_file.open("r", encoding="utf-8", newline="") as handle:
            source_rows = csv.DictReader(handle)
            seen: set[str] = set()
            for index, transaction in enumerate(source_rows):
                transaction_id = transaction["transaction_id"]
                if transaction_id in seen:
                    continue
                seen.add(transaction_id)
                if len(seen) > config.transactions:
                    break
                timestamp = datetime.fromisoformat(transaction["transaction_timestamp"])
                paid_at = timestamp + timedelta(seconds=rng.randint(1, 180))
                yield {
                    "payment_id": f"PAY{transaction_id[3:]}",
                    "transaction_id": transaction_id,
                    "payment_method": methods.get(transaction["source_channel"], "BANK_TRANSFER"),
                    "payment_status": transaction["transaction_status"],
                    "payment_timestamp": paid_at.isoformat(timespec="seconds"),
                    "payment_reference": f"PAYREF{index + 1:010d}",
                }
    else:
        with transaction_file.open("r", encoding="utf-8") as handle:
            seen: set[str] = set()
            index = 0
            for line in handle:
                transaction = json.loads(line)
                transaction_id = transaction["transaction_id"]
                if transaction_id in seen:
                    continue
                seen.add(transaction_id)
                if len(seen) > config.transactions:
                    break
                timestamp = datetime.fromisoformat(transaction["transaction_timestamp"])
                paid_at = timestamp + timedelta(seconds=rng.randint(1, 180))
                index += 1
                yield {
                    "payment_id": f"PAY{transaction_id[3:]}",
                    "transaction_id": transaction_id,
                    "payment_method": methods.get(transaction["source_channel"], "BANK_TRANSFER"),
                    "payment_status": transaction["transaction_status"],
                    "payment_timestamp": paid_at.isoformat(timespec="seconds"),
                    "payment_reference": f"PAYREF{index:010d}",
                }


def _loan_rows(config: GenerationConfig, rng: random.Random):
    customers = _identifiers("CUS", config.customers)
    for index, loan_id in enumerate(_identifiers("LOAN", config.loans)):
        customer_index = rng.randrange(len(customers))
        registered = _registration_date(customer_index)
        loan_start = registered + timedelta(days=rng.randint(0, (date(2025, 1, 1) - registered).days))
        loan_end = loan_start + timedelta(days=365 * rng.randint(1, 20))
        yield {
            "loan_id": loan_id,
            "customer_id": customers[customer_index],
            "loan_type": rng.choice(("HOME", "AUTO", "PERSONAL", "EDUCATION")),
            "loan_amount": f"{rng.uniform(50_000, 8_000_000):.2f}",
            "interest_rate": f"{rng.uniform(6.5, 18.0):.2f}",
            "loan_start_date": loan_start.isoformat(),
            "loan_end_date": loan_end.isoformat(),
            "loan_status": rng.choice(("ACTIVE", "ACTIVE", "CLOSED", "DEFAULTED")),
        }


def generate_dataset(config: GenerationConfig, output_dir: Path) -> dict[str, int]:
    """Create configured CSV/JSONL files and a reproducibility manifest."""
    config.validate()
    output_dir.mkdir(parents=True, exist_ok=True)
    rng = random.Random(config.seed)
    counts: dict[str, int] = {}
    counts["branches"] = _write_rows(output_dir / "branches", _branch_rows(config), config.output_format)
    counts["merchants"] = _write_rows(output_dir / "merchants", _merchant_rows(config, rng), config.output_format)
    counts["customers"] = _write_rows(output_dir / "customers", _customer_rows(config, rng), config.output_format)
    account_ids, account_customers, account_rows = _account_rows(config, rng)
    counts["accounts"] = _write_rows(output_dir / "accounts", account_rows, config.output_format)
    counts["transactions"] = _write_rows(output_dir / "transactions", _transaction_rows(config, rng, account_ids, account_customers), config.output_format)
    transaction_path = output_dir / "transactions"
    counts["payments"] = _write_rows(output_dir / "payments", _payment_rows(config, rng, transaction_path), config.output_format)
    counts["loans"] = _write_rows(output_dir / "loans", _loan_rows(config, rng), config.output_format)
    manifest = {"seed": config.seed, "config": asdict(config), "record_counts": counts}
    (output_dir / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return counts


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=("demo", "target"), default="demo")
    parser.add_argument("--output", type=Path, default=None, help="Output folder; defaults to data/raw/generated/<UTC timestamp>")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--format", dest="output_format", choices=("csv", "jsonl", "both"), default="csv")
    parser.add_argument("--missing-rate", type=float, default=0.0)
    parser.add_argument("--invalid-rate", type=float, default=0.0)
    parser.add_argument("--duplicate-rate", type=float, default=0.0)
    return parser.parse_args()


def main() -> int:
    args = _parse_args()
    target = args.profile == "target"
    config = GenerationConfig(
        customers=100_000 if target else 100,
        accounts=200_000 if target else 200,
        merchants=50_000 if target else 50,
        transactions=1_000_000 if target else 1_000,
        branches=200 if target else 20,
        loans=50_000 if target else 50,
        seed=args.seed,
        missing_rate=args.missing_rate,
        invalid_rate=args.invalid_rate,
        duplicate_rate=args.duplicate_rate,
        output_format=args.output_format,
    )
    output = args.output or Path("data/raw/generated") / datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    counts = generate_dataset(config, output)
    print(f"Synthetic data written to {output.resolve()}")
    for entity, count in counts.items():
        print(f"{entity:14} {count:,} records")
    print("All identifiers and contact details are synthetic; email addresses use example.invalid.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
