"""Apply configurable pipeline quality gates to the Silver reconciliation report."""

from __future__ import annotations

import argparse
import json
import tomllib
from datetime import UTC, datetime
from pathlib import Path


def check_report(report_path: Path, rules_path: Path = Path("config/quality_rules.toml")) -> int:
    report = json.loads(report_path.read_text(encoding="utf-8"))
    rules = tomllib.loads(rules_path.read_text(encoding="utf-8")).get("quality_gate", {})
    max_reject = float(rules.get("maximum_rejected_row_percent", 5.0))
    require_reconciliation = bool(rules.get("require_source_target_reconciliation", True))
    max_freshness_hours = float(rules.get("maximum_freshness_hours", 24.0))
    generated_at = datetime.fromisoformat(report["generated_at"])
    failures = []
    for entity, stats in report.get("entities", {}).items():
        total = int(stats.get("bronze_rows", 0))
        rejected = int(stats.get("rejected_rows", 0))
        percent = 100.0 * rejected / total if total else 0.0
        reconciled = bool(stats.get("reconciliation_passed", False))
        print(f"{entity:14} rejected={rejected:>7,}/{total:<7,} ({percent:6.2f}%) reconciled={reconciled}")
        if percent > max_reject:
            failures.append(f"{entity}: reject rate {percent:.2f}% exceeds {max_reject:.2f}%")
        if require_reconciliation and not reconciled:
            failures.append(f"{entity}: source and target counts do not reconcile")
        latest_value = stats.get("latest_ingested_at")
        if latest_value:
            latest = datetime.fromisoformat(latest_value)
            if latest.tzinfo is None:
                latest = latest.replace(tzinfo=UTC)
            age_hours = max(0.0, (generated_at - latest).total_seconds() / 3600)
            print(f"{'':14} latest ingestion age={age_hours:.2f}h (limit {max_freshness_hours:.2f}h)")
            if age_hours > max_freshness_hours:
                failures.append(f"{entity}: latest ingestion is {age_hours:.2f}h old")
    if failures:
        print("Quality gate failed:")
        for failure in failures:
            print(f"- {failure}")
        return 1
    print("Quality gate passed.")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, default=Path("data/silver/quality_report.json"))
    parser.add_argument("--rules", type=Path, default=Path("config/quality_rules.toml"))
    args = parser.parse_args()
    return check_report(args.report, args.rules)


if __name__ == "__main__":
    raise SystemExit(main())
