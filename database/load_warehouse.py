"""Bulk-load Silver/Gold CSVs into the PostgreSQL star schema using psycopg 3."""

from __future__ import annotations

import argparse
import csv
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from dotenv import load_dotenv

from src.transformation.scd import merge_customer_scd2, merge_scd1

load_dotenv(ROOT / ".env")

COPY_COLUMNS = {
    "stg_customer": ("customer_id", "customer_name", "email", "phone_number", "city", "state", "customer_status", "registration_date"),
    "stg_branch": ("branch_id", "branch_name", "branch_city", "branch_state", "branch_code"),
    "stg_merchant": ("merchant_id", "merchant_name", "merchant_category", "merchant_location", "merchant_status"),
    "stg_account": ("account_id", "customer_id", "account_type", "account_balance", "account_opening_date", "branch_id", "account_status"),
    "stg_transaction": ("transaction_id", "customer_id", "account_id", "transaction_type", "transaction_amount", "transaction_currency", "transaction_timestamp", "transaction_status", "source_channel", "merchant_id", "location", "reference_number", "date_key", "branch_id"),
    "stg_payment": ("payment_id", "transaction_id", "payment_method", "payment_status", "payment_timestamp", "payment_reference"),
    "stg_loan": ("loan_id", "customer_id", "loan_type", "loan_amount", "interest_rate", "loan_start_date", "loan_end_date", "loan_status"),
}


def _copy_csv(cur, table: str, path: Path) -> int:
    columns = COPY_COLUMNS[table]
    cur.execute(f"TRUNCATE TABLE {table}")
    if not path.exists():
        return 0
    count = 0
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        with cur.copy(f"COPY {table} ({', '.join(columns)}) FROM STDIN") as copy:
            for row in reader:
                copy.write_row(tuple(row.get(column) or None for column in columns))
                count += 1
    return count


def load_warehouse(data_root: Path) -> dict[str, int]:
    try:
        import psycopg
    except ImportError as exc:
        raise RuntimeError("Install PostgreSQL support with: python -m pip install -r requirements-warehouse.txt") from exc

    password = os.getenv("POSTGRES_PASSWORD")
    if not password:
        raise RuntimeError("Set POSTGRES_PASSWORD in .env before loading PostgreSQL")
    conninfo = {
        "host": os.getenv("POSTGRES_HOST", "localhost"),
        "port": int(os.getenv("POSTGRES_PORT", "5432")),
        "dbname": os.getenv("POSTGRES_DB", "banking"),
        "user": os.getenv("POSTGRES_USER", "banking_app"),
        "password": password,
    }
    silver, gold = data_root / "silver", data_root / "gold"
    ddl = (ROOT / "database" / "warehouse_schema.sql").read_text(encoding="utf-8")
    with psycopg.connect(**conninfo) as connection, connection.cursor() as cur:
            cur.execute(ddl)
            counts = {
                "customers": _copy_csv(cur, "stg_customer", silver / "customers.csv"),
                "branches": _copy_csv(cur, "stg_branch", silver / "branches.csv"),
                "merchants": _copy_csv(cur, "stg_merchant", silver / "merchants.csv"),
                "accounts": _copy_csv(cur, "stg_account", silver / "accounts.csv"),
                "transactions": _copy_csv(cur, "stg_transaction", gold / "fact_transactions.csv"),
                "payments": _copy_csv(cur, "stg_payment", silver / "payments.csv"),
                "loans": _copy_csv(cur, "stg_loan", silver / "loans.csv"),
            }
            merge_customer_scd2(cur)
            for dimension in ("branch", "merchant", "account"):
                merge_scd1(cur, dimension)
            cur.execute("""
                WITH all_dates AS (
                    SELECT to_date(date_key, 'YYYYMMDD') AS d FROM stg_transaction WHERE date_key IS NOT NULL
                    UNION SELECT payment_timestamp::TIMESTAMPTZ::DATE FROM stg_payment WHERE payment_timestamp IS NOT NULL
                    UNION SELECT loan_start_date::DATE FROM stg_loan WHERE loan_start_date IS NOT NULL
                )
                INSERT INTO dim_date (date_key, full_date, year, quarter, month, month_name, day, day_of_week, is_weekend)
                SELECT to_char(d, 'YYYYMMDD')::INTEGER, d, EXTRACT(YEAR FROM d), EXTRACT(QUARTER FROM d),
                       EXTRACT(MONTH FROM d), to_char(d, 'FMMonth'), EXTRACT(DAY FROM d),
                       EXTRACT(ISODOW FROM d), EXTRACT(ISODOW FROM d) IN (6, 7)
                FROM all_dates WHERE d IS NOT NULL
                ON CONFLICT (date_key) DO NOTHING
            """)
            cur.execute("INSERT INTO dim_payment_method(payment_method) SELECT DISTINCT payment_method FROM stg_payment WHERE payment_method IS NOT NULL ON CONFLICT DO NOTHING")
            cur.execute("""
                INSERT INTO fact_transactions (transaction_id, customer_sk, account_sk, merchant_sk, branch_sk, date_key,
                    transaction_type, transaction_amount, transaction_currency, transaction_status, source_channel, transaction_timestamp, location)
                SELECT t.transaction_id, c.customer_sk, a.account_sk, m.merchant_sk, b.branch_sk, t.date_key::INTEGER,
                       t.transaction_type, t.transaction_amount::NUMERIC, t.transaction_currency, t.transaction_status,
                       t.source_channel, t.transaction_timestamp::TIMESTAMPTZ, t.location
                FROM stg_transaction t
                JOIN dim_customer c ON c.customer_id=t.customer_id
                    AND to_date(t.date_key, 'YYYYMMDD') BETWEEN c.valid_from AND c.valid_to
                JOIN dim_account a ON a.account_id=t.account_id
                LEFT JOIN dim_merchant m ON m.merchant_id=NULLIF(t.merchant_id, '')
                LEFT JOIN dim_branch b ON b.branch_id=NULLIF(t.branch_id, '')
                ON CONFLICT (transaction_id) DO UPDATE SET customer_sk=EXCLUDED.customer_sk,
                    account_sk=EXCLUDED.account_sk, merchant_sk=EXCLUDED.merchant_sk, branch_sk=EXCLUDED.branch_sk,
                    date_key=EXCLUDED.date_key, transaction_amount=EXCLUDED.transaction_amount,
                    transaction_status=EXCLUDED.transaction_status
            """)
            cur.execute("""
                INSERT INTO fact_payments (payment_id, transaction_sk, payment_method_sk, date_key, payment_status, payment_reference)
                SELECT p.payment_id, t.transaction_sk, pm.payment_method_sk,
                       to_char(p.payment_timestamp::TIMESTAMPTZ::DATE, 'YYYYMMDD')::INTEGER,
                       p.payment_status, p.payment_reference
                FROM stg_payment p JOIN fact_transactions t USING (transaction_id)
                JOIN dim_payment_method pm USING (payment_method)
                ON CONFLICT (payment_id) DO UPDATE SET transaction_sk=EXCLUDED.transaction_sk,
                    payment_method_sk=EXCLUDED.payment_method_sk, date_key=EXCLUDED.date_key,
                    payment_status=EXCLUDED.payment_status
            """)
            cur.execute("""
                INSERT INTO fact_loans (loan_id, customer_sk, date_key, loan_type, loan_amount, interest_rate, loan_status)
                SELECT l.loan_id, c.customer_sk, to_char(l.loan_start_date::DATE, 'YYYYMMDD')::INTEGER,
                       l.loan_type, l.loan_amount::NUMERIC, l.interest_rate::NUMERIC, l.loan_status
                FROM stg_loan l JOIN dim_customer c ON c.customer_id=l.customer_id
                    AND l.loan_start_date::DATE BETWEEN c.valid_from AND c.valid_to
                ON CONFLICT (loan_id) DO UPDATE SET customer_sk=EXCLUDED.customer_sk, loan_type=EXCLUDED.loan_type,
                    loan_amount=EXCLUDED.loan_amount, interest_rate=EXCLUDED.interest_rate, loan_status=EXCLUDED.loan_status
            """)
    return counts


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path, default=Path("data"))
    args = parser.parse_args()
    counts = load_warehouse(args.data_root)
    print("Warehouse stage row counts:")
    for entity, count in counts.items():
        print(f"  {entity:14} {count:>10,}")
    print("Star-schema load committed. Fact tables are upserted by business identifier.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
