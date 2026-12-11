"""Incrementally extract PostgreSQL table rows to a Bronze JSONL snapshot."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
from datetime import UTC, datetime
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / ".env")
IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def extract_table(table: str, entity: str, bronze_root: Path, incremental_column: str | None = None, since: str | None = None, batch_size: int = 2000) -> dict:
    try:
        import psycopg
        from psycopg import sql
    except ImportError as exc:
        raise RuntimeError("Install PostgreSQL support with: python -m pip install -r requirements-warehouse.txt") from exc
    parts = table.split(".")
    if len(parts) not in (1, 2) or any(not IDENTIFIER.fullmatch(part) for part in parts):
        raise ValueError("table must be a simple table or schema.table identifier")
    if incremental_column and not IDENTIFIER.fullmatch(incremental_column):
        raise ValueError("incremental_column must be a simple SQL identifier")
    if not IDENTIFIER.fullmatch(entity):
        raise ValueError("entity must be a simple identifier")
    password = os.getenv("POSTGRES_PASSWORD")
    if not password:
        raise RuntimeError("Set POSTGRES_PASSWORD in .env or the process environment")
    conninfo = {
        "host": os.getenv("POSTGRES_HOST", "localhost"),
        "port": int(os.getenv("POSTGRES_PORT", "5432")),
        "dbname": os.getenv("POSTGRES_DB", "banking"),
        "user": os.getenv("POSTGRES_USER", "banking_app"),
        "password": password,
    }
    ingestion_time = datetime.now(UTC)
    date_partition = ingestion_time.strftime("%Y-%m-%d")
    output_dir = bronze_root / entity / f"ingest_date={date_partition}"
    output_dir.mkdir(parents=True, exist_ok=True)
    temp = output_dir / "postgres-extract.jsonl.tmp"
    digest = hashlib.sha256()
    rows_written = 0
    maximum_value = since
    query = sql.SQL("SELECT * FROM {} ORDER BY {}")
    values = []
    if incremental_column and since is not None:
        query = sql.SQL("SELECT * FROM {} WHERE {} > %s ORDER BY {}")
        values = [since]

    with psycopg.connect(**conninfo) as connection, connection.cursor(name="banking_source_extract") as cursor:
            table_identifier = sql.Identifier(*parts)
            if incremental_column and since is not None:
                cursor.execute(query.format(table_identifier, sql.Identifier(incremental_column), sql.Identifier(incremental_column)), values)
            else:
                cursor.execute(query.format(table_identifier, sql.Identifier(incremental_column or parts[-1])), values)
            columns = [column.name for column in cursor.description]
            with temp.open("w", encoding="utf-8") as handle:
                while batch := cursor.fetchmany(batch_size):
                    for values_row in batch:
                        record = dict(zip(columns, values_row))
                        if incremental_column and record.get(incremental_column) is not None:
                            maximum_value = str(record[incremental_column])
                        envelope = {
                            "_record": record,
                            "_metadata": {
                                "source": "postgresql",
                                "source_table": table,
                                "ingested_at": ingestion_time.isoformat(timespec="microseconds"),
                                "ingestion_date": date_partition,
                                "entity": entity,
                            },
                        }
                        line = json.dumps(envelope, default=str, separators=(",", ":"), ensure_ascii=False) + "\n"
                        handle.write(line)
                        digest.update((json.dumps(record, default=str, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8"))
                        rows_written += 1
    checksum = digest.hexdigest()
    target = output_dir / f"postgres-{entity}-{checksum[:12]}.jsonl"
    if target.exists():
        temp.unlink(missing_ok=True)
        status = "SKIPPED"
    else:
        temp.replace(target)
        status = "SUCCESS"

    if incremental_column and maximum_value is not None:
        state_path = bronze_root / "_audit" / "postgres_watermarks.json"
        state_path.parent.mkdir(parents=True, exist_ok=True)
        state = json.loads(state_path.read_text(encoding="utf-8")) if state_path.exists() else {}
        state[f"{table}.{incremental_column}"] = maximum_value
        temp_state = state_path.with_suffix(".json.tmp")
        temp_state.write_text(json.dumps(state, indent=2), encoding="utf-8")
        temp_state.replace(state_path)

    audit_path = bronze_root / "_audit" / "ingestion_audit.jsonl"
    audit_path.parent.mkdir(parents=True, exist_ok=True)
    audit = {
        "source": "postgresql",
        "source_table": table,
        "entity": entity,
        "source_sha256": checksum,
        "ingested_at": ingestion_time.isoformat(timespec="microseconds"),
        "rows_read": rows_written,
        "rows_written": rows_written if status == "SUCCESS" else 0,
        "status": status,
        "bronze_path": str(target),
        "incremental_column": incremental_column,
        "max_watermark": maximum_value,
    }
    with audit_path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(audit, default=str, separators=(",", ":")) + "\n")
    return audit


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--table", required=True)
    parser.add_argument("--entity", required=True)
    parser.add_argument("--bronze-root", type=Path, default=Path("data/bronze"))
    parser.add_argument("--incremental-column")
    parser.add_argument("--since", help="Optional initial watermark; subsequent values are stored in the Bronze audit folder")
    parser.add_argument("--batch-size", type=int, default=2000)
    args = parser.parse_args()
    if args.incremental_column and args.since is None:
        state_path = args.bronze_root / "_audit" / "postgres_watermarks.json"
        if state_path.exists():
            state = json.loads(state_path.read_text(encoding="utf-8"))
            args.since = state.get(f"{args.table}.{args.incremental_column}")
    result = extract_table(args.table, args.entity, args.bronze_root, args.incremental_column, args.since, args.batch_size)
    print(f"PostgreSQL extraction {result['status'].lower()}: {result['rows_written']:,} row(s) → {result['bronze_path']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
