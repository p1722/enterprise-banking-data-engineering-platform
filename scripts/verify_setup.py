"""Verify project structure and local prerequisites without external services."""

from __future__ import annotations

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
REQUIRED_DIRECTORIES = (
    "config",
    "data/raw",
    "data/bronze",
    "data/silver",
    "data/gold",
    "database",
    "src/data_generation",
    "src/ingestion",
    "src/streaming",
    "src/processing",
    "src/transformation",
    "src/quality",
    "src/analytics",
    "src/common",
    "airflow/dags",
    "tests",
    "docker",
    "azure",
    ".github/workflows",
    "notebooks",
    "dashboards",
    "docs",
    "scripts",
)
REQUIRED_FILES = (
    ".env.example",
    ".gitignore",
    "README.md",
    "docs/architecture.md",
    "pyproject.toml",
    "requirements.txt",
    "docker-compose.yml",
    "database/source_schema.sql",
    "database/warehouse_schema.sql",
    "scripts/run_local_pipeline.py",
    "src/data_generation/generator.py",
    "src/processing/medallion.py",
    "tests/test_local_pipeline.py",
)


def main() -> int:
    """Print scaffold checks and return a non-zero exit code if anything is missing."""
    failed = False

    for relative_path in REQUIRED_DIRECTORIES:
        path = PROJECT_ROOT / relative_path
        exists = path.is_dir()
        print(f"{'PASS' if exists else 'FAIL'} directory: {relative_path}")
        failed |= not exists

    for relative_path in REQUIRED_FILES:
        path = PROJECT_ROOT / relative_path
        exists = path.is_file()
        print(f"{'PASS' if exists else 'FAIL'} file: {relative_path}")
        failed |= not exists

    gitignore = (PROJECT_ROOT / ".gitignore").read_text(encoding="utf-8")
    for required_rule in (".env", "data/**", "!.env.example"):
        present = required_rule in gitignore
        print(f"{'PASS' if present else 'FAIL'} Git ignore rule: {required_rule}")
        failed |= not present

    if sys.version_info < (3, 11):  # noqa: UP036 - keep a helpful runtime diagnostic.
        print("FAIL Python runtime: Python 3.11 or newer is required")
        failed = True
    else:
        print(f"PASS Python runtime: {sys.version.split()[0]}")

    if failed:
        print("\nProject structure verification failed. Review the failed checks above.")
        return 1

    print("\nProject structure verification passed. External services were not started.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
