"""Run the complete dependency-free synthetic batch demo from raw to Gold."""

from __future__ import annotations

import argparse
import json
import platform
import sys
from datetime import UTC, datetime
from pathlib import Path
from time import perf_counter

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.data_generation.generator import GenerationConfig, generate_dataset
from src.ingestion.batch import discover_sources, ingest_file
from src.processing.medallion import process_medallion


def run_pipeline(
    data_root: Path = Path("data"),
    profile: str = "demo",
    seed: int = 42,
    transactions: int | None = None,
    customers: int | None = None,
    accounts: int | None = None,
    merchants: int | None = None,
    branches: int | None = None,
    loans: int | None = None,
    missing_rate: float = 0.0,
    invalid_rate: float = 0.0,
    duplicate_rate: float = 0.0,
    output_format: str = "csv",
) -> dict:
    """Generate one source snapshot, ingest it idempotently, and build all local layers."""
    if profile not in {"demo", "target"}:
        raise ValueError("profile must be 'demo' or 'target'")
    target = profile == "target"
    config = GenerationConfig(
        customers=customers if customers is not None else (100_000 if target else 100),
        accounts=accounts if accounts is not None else (200_000 if target else 200),
        merchants=merchants if merchants is not None else (50_000 if target else 50),
        transactions=transactions if transactions is not None else (1_000_000 if target else 1_000),
        branches=branches if branches is not None else (200 if target else 20),
        loans=loans if loans is not None else (50_000 if target else 50),
        seed=seed,
        missing_rate=missing_rate,
        invalid_rate=invalid_rate,
        duplicate_rate=duplicate_rate,
        output_format=output_format,
    )
    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    source_dir = data_root / "raw" / "generated" / run_id
    pipeline_started = perf_counter()
    stage_started = perf_counter()
    generated = generate_dataset(config, source_dir)
    generation_seconds = perf_counter() - stage_started
    stage_started = perf_counter()
    sources = discover_sources(source_dir)
    if output_format == "both":
        sources = [path for path in sources if path.suffix.lower() != ".jsonl"]
    ingestion = [ingest_file(path, data_root / "bronze") for path in sources]
    ingestion_seconds = perf_counter() - stage_started
    stage_started = perf_counter()
    report = process_medallion(data_root, PROJECT_ROOT / "config" / "anomaly_rules.toml")
    processing_seconds = perf_counter() - stage_started
    elapsed_seconds = perf_counter() - pipeline_started
    performance = {
        "run_id": run_id,
        "record_counts": generated,
        "stage_seconds": {
            "generation": round(generation_seconds, 4),
            "batch_ingestion": round(ingestion_seconds, 4),
            "silver_gold_transform": round(processing_seconds, 4),
            "total": round(elapsed_seconds, 4),
        },
        "runtime": {"python": platform.python_version(), "platform": platform.platform()},
        "note": "Local demonstration measurement. Not a production benchmark or SLA.",
    }
    (data_root / "gold" / "performance.json").write_text(json.dumps(performance, indent=2), encoding="utf-8")
    summary = {
        "run_id": run_id,
        "source_dir": str(source_dir),
        "generated_rows": generated,
        "source_files": len(ingestion),
        "bronze_rows_written": sum(result["rows_written"] for result in ingestion),
        "bronze_files_skipped": sum(result["status"] == "SKIPPED" for result in ingestion),
        "stage_seconds": performance["stage_seconds"],
        "performance_report": str(data_root / "gold" / "performance.json"),
        "quality_report": str(data_root / "silver" / "quality_report.json"),
        "gold": report["gold"],
    }
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=("demo", "target"), default="demo")
    parser.add_argument("--data-root", type=Path, default=Path("data"))
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--customers", type=int)
    parser.add_argument("--accounts", type=int)
    parser.add_argument("--merchants", type=int)
    parser.add_argument("--branches", type=int)
    parser.add_argument("--transactions", type=int)
    parser.add_argument("--loans", type=int)
    parser.add_argument("--missing-rate", type=float, default=0.0)
    parser.add_argument("--invalid-rate", type=float, default=0.0)
    parser.add_argument("--duplicate-rate", type=float, default=0.0)
    parser.add_argument("--format", dest="output_format", choices=("csv", "jsonl", "both"), default="csv")
    args = parser.parse_args()
    summary = run_pipeline(
        data_root=args.data_root,
        profile=args.profile,
        seed=args.seed,
        transactions=args.transactions,
        customers=args.customers,
        accounts=args.accounts,
        merchants=args.merchants,
        branches=args.branches,
        loans=args.loans,
        missing_rate=args.missing_rate,
        invalid_rate=args.invalid_rate,
        duplicate_rate=args.duplicate_rate,
        output_format=args.output_format,
    )
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
