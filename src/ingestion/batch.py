"""Idempotent CSV/JSON batch ingestion into a metadata-preserving Bronze lake."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import re
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

LOGGER = logging.getLogger("banking.ingestion")
SUPPORTED_SUFFIXES = {".csv", ".jsonl", ".ndjson", ".json"}
ENTITY_PATTERN = re.compile(r"^[A-Za-z0-9_-]+$")


def _checksum(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _source_records(path: Path) -> Iterator[dict]:
    suffix = path.suffix.lower()
    if suffix == ".csv":
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            yield from csv.DictReader(handle)
    elif suffix in {".jsonl", ".ndjson"}:
        with path.open("r", encoding="utf-8") as handle:
            for line_number, line in enumerate(handle, start=1):
                if not line.strip():
                    continue
                try:
                    value = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise ValueError(f"{path}:{line_number}: invalid JSON: {exc.msg}") from exc
                if not isinstance(value, dict):
                    raise TypeError(f"{path}:{line_number}: each JSONL value must be an object")
                yield value
    elif suffix == ".json":
        with path.open("r", encoding="utf-8") as handle:
            value = json.load(handle)
        if isinstance(value, dict):
            value = value.get("records", [value])
        if not isinstance(value, list):
            raise ValueError(f"{path}: JSON must contain an object or array of objects")
        for row_number, row in enumerate(value, start=1):
            if not isinstance(row, dict):
                raise TypeError(f"{path}: JSON row {row_number} is not an object")
            yield row
    else:
        raise ValueError(f"Unsupported source format: {path.suffix}")


def _completed_sources(audit_path: Path) -> set[tuple[str, str]]:
    completed: set[tuple[str, str]] = set()
    if not audit_path.exists():
        return completed
    with audit_path.open("r", encoding="utf-8") as handle:
        for line in handle:
            try:
                audit = json.loads(line)
            except json.JSONDecodeError:
                continue
            if audit.get("status") == "SUCCESS":
                completed.add((audit.get("entity", ""), audit.get("source_sha256", "")))
    return completed


def ingest_file(source: Path, bronze_root: Path, entity: str | None = None) -> dict:
    """Write one source to an atomic, content-addressed Bronze JSONL file."""
    if not source.is_file() or source.suffix.lower() not in SUPPORTED_SUFFIXES:
        raise ValueError(f"Not a supported input file: {source}")
    entity_name = entity or source.stem
    if not ENTITY_PATTERN.fullmatch(entity_name):
        raise ValueError(f"Unsafe entity name: {entity_name}")

    audit_dir = bronze_root / "_audit"
    audit_dir.mkdir(parents=True, exist_ok=True)
    audit_path = audit_dir / "ingestion_audit.jsonl"
    checksum = _checksum(source)
    if (entity_name, checksum) in _completed_sources(audit_path):
        return {"source": str(source), "status": "SKIPPED", "rows_written": 0, "source_sha256": checksum}

    ingestion_time = datetime.now(UTC)
    partition = ingestion_time.strftime("%Y-%m-%d")
    destination_dir = bronze_root / entity_name / f"ingest_date={partition}"
    destination_dir.mkdir(parents=True, exist_ok=True)
    target = destination_dir / f"{source.stem}-{checksum[:12]}.jsonl"
    temp = target.with_suffix(".jsonl.tmp")
    row_count = 0
    try:
        with temp.open("w", encoding="utf-8", newline="") as handle:
            for record in _source_records(source):
                envelope = {
                    "_record": record,
                    "_metadata": {
                        "source_path": str(source.resolve()),
                        "source_sha256": checksum,
                        "ingested_at": ingestion_time.isoformat(timespec="seconds"),
                        "ingestion_date": partition,
                        "entity": entity_name,
                    },
                }
                handle.write(json.dumps(envelope, separators=(",", ":"), ensure_ascii=False) + "\n")
                row_count += 1
        temp.replace(target)
    except Exception:
        temp.unlink(missing_ok=True)
        raise

    audit = {
        "source_path": str(source.resolve()),
        "entity": entity_name,
        "source_sha256": checksum,
        "ingested_at": ingestion_time.isoformat(timespec="seconds"),
        "rows_read": row_count,
        "rows_written": row_count,
        "status": "SUCCESS",
        "bronze_path": str(target),
    }
    with audit_path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(audit, separators=(",", ":")) + "\n")
    LOGGER.info("Ingested %s rows from %s", row_count, source)
    return audit


def discover_sources(source: Path) -> list[Path]:
    if source.is_file():
        return [source]
    if not source.is_dir():
        raise FileNotFoundError(source)
    return sorted(
        path
        for path in source.rglob("*")
        if path.is_file() and path.name.lower() != "manifest.json" and path.suffix.lower() in SUPPORTED_SUFFIXES
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True, help="One file or a directory of CSV/JSON sources")
    parser.add_argument("--entity", help="Override entity name when ingesting a single file")
    parser.add_argument("--bronze-root", type=Path, default=Path("data/bronze"))
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args()
    logging.basicConfig(level=getattr(logging, args.log_level.upper(), logging.INFO), format="%(asctime)s %(levelname)s %(message)s")

    sources = discover_sources(args.input)
    if not sources:
        raise SystemExit(f"No CSV or JSON source files found under {args.input}")
    results = []
    for source in sources:
        override = args.entity if len(sources) == 1 else None
        results.append(ingest_file(source, args.bronze_root, override))
    written = sum(result["rows_written"] for result in results)
    skipped = sum(result["status"] == "SKIPPED" for result in results)
    print(f"Bronze ingestion complete: {written:,} rows written; {skipped} source file(s) skipped as already ingested.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
