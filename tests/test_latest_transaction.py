import csv
import json
from pathlib import Path

from src.processing.medallion import SCHEMAS, process_medallion


def write_bronze(root: Path, entity: str, values: tuple, ingested_at: str, name: str) -> None:
    folder = root / "bronze" / entity
    folder.mkdir(parents=True, exist_ok=True)
    envelope = {
        "_record": dict(zip(SCHEMAS[entity], values)),
        "_metadata": {"ingested_at": ingested_at},
    }
    (folder / f"{name}.jsonl").write_text(json.dumps(envelope) + "\n", encoding="utf-8")


def test_silver_keeps_latest_transaction(tmp_path):
    old = "2026-01-01T00:00:00+00:00"
    new = "2026-01-02T00:00:00+00:00"
    write_bronze(tmp_path, "customers", ("C1", "Test", "1990-01-01", "F", "", "", "Pune", "MH", "India", "2020-01-01", "ACTIVE"), old, "a")
    write_bronze(tmp_path, "branches", ("B1", "Main", "Pune", "MH", "P1"), old, "a")
    write_bronze(tmp_path, "accounts", ("A1", "C1", "SAVINGS", "1000", "2020-01-02", "B1", "ACTIVE"), old, "a")

    # The older file is read first (a_ before b_). The old code kept it; the newer one must win.
    for status, ingested_at, name in (("PENDING", old, "a_old"), ("SUCCESS", new, "b_new")):
        values = ("T1", "C1", "A1", "PAYMENT", "100", "INR", "2025-01-01T10:00:00+00:00", status, "UPI", "", "Pune", "R1")
        write_bronze(tmp_path, "transactions", values, ingested_at, name)

    process_medallion(tmp_path, Path("config/anomaly_rules.toml"))

    with (tmp_path / "silver" / "transactions.csv").open(encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert [row["transaction_status"] for row in rows] == ["SUCCESS"]
