"""Load validated Silver CSVs into the synthetic PostgreSQL operational schema."""

from __future__ import annotations

import argparse
import csv
import os
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")

TABLES = (
    ("branches", "branch_id"),
    ("customers", "customer_id"),
    ("merchants", "merchant_id"),
    ("accounts", "account_id"),
    ("transactions", "transaction_id"),
    ("payments", "payment_id"),
    ("loans", "loan_id"),
)


def _merge_csv(cur, data_dir: Path, table: str, primary_key: str) -> int:
    try:
        from psycopg import sql
    except ImportError as exc:
        raise RuntimeError("Install PostgreSQL support with requirements-warehouse.txt") from exc
    path = data_dir / f"{table}.csv"
    if not path.exists():
        return 0
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        columns = tuple(reader.fieldnames or ())
        if primary_key not in columns:
            raise ValueError(f"{path} is missing the key column {primary_key}")
        stage = f"stage_{table}"
        cur.execute(sql.SQL("CREATE TEMP TABLE {} (LIKE {} INCLUDING DEFAULTS) ON COMMIT DROP").format(sql.Identifier(stage), sql.Identifier(table)))
        with cur.copy(sql.SQL("COPY {} ({}) FROM STDIN").format(sql.Identifier(stage), sql.SQL(", ").join(map(sql.Identifier, columns)))) as copy:
            for row in reader:
                copy.write_row(tuple(row.get(column) or None for column in columns))
    mutable = tuple(column for column in columns if column != primary_key)
    assignments = sql.SQL(", ").join(sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(column), sql.Identifier(column)) for column in mutable)
    distinct_columns = sql.SQL(", ").join(map(sql.Identifier, columns))
    insert_columns = sql.SQL(", ").join(map(sql.Identifier, columns))
    cur.execute(
        sql.SQL("INSERT INTO {} ({}) SELECT DISTINCT ON ({}) {} FROM {} ORDER BY {} ON CONFLICT ({}) DO UPDATE SET {}")
        .format(
            sql.Identifier(table), insert_columns, sql.Identifier(primary_key), distinct_columns, sql.Identifier(stage),
            sql.Identifier(primary_key), sql.Identifier(primary_key), assignments,
        )
    )
    return cur.rowcount


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path, default=Path("data"))
    args = parser.parse_args()
    password = os.getenv("POSTGRES_PASSWORD")
    if not password:
        raise SystemExit("Set POSTGRES_PASSWORD in .env before loading PostgreSQL")
    try:
        import psycopg
    except ImportError as exc:
        raise SystemExit("Install PostgreSQL support with: python -m pip install -r requirements-warehouse.txt") from exc
    connection_info = {
        "host": os.getenv("POSTGRES_HOST", "localhost"),
        "port": int(os.getenv("POSTGRES_PORT", "5432")),
        "dbname": os.getenv("POSTGRES_DB", "banking"),
        "user": os.getenv("POSTGRES_USER", "banking_app"),
        "password": password,
    }
    counts = {}
    with psycopg.connect(**connection_info) as connection, connection.cursor() as cursor:
        for table, key in TABLES:
            counts[table] = _merge_csv(cursor, args.data_root / "silver", table, key)
    for table, count in counts.items():
        print(f"{table:14} {count:>10,} row(s) inserted or updated")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
