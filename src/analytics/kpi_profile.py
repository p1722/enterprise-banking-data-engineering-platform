"""Profile Gold facts with Pandas/NumPy; read one amount column at a time."""

from __future__ import annotations

import argparse
import json
from pathlib import Path


def profile_transactions(fact_path: Path, output_path: Path) -> dict:
    try:
        import numpy as np
        import pandas as pd
    except ImportError as exc:
        raise RuntimeError("Install Pandas/NumPy support with: python -m pip install -r requirements-analytics.txt") from exc
    frame = pd.read_csv(fact_path, usecols=["transaction_amount", "source_channel", "transaction_status"], dtype={"source_channel": "string", "transaction_status": "string"})
    amounts = pd.to_numeric(frame["transaction_amount"], errors="coerce").dropna().to_numpy(dtype="float64")
    grouped = frame.groupby(["source_channel", "transaction_status"], dropna=False).size().reset_index(name="count")
    summary = {
        "fact_path": str(fact_path),
        "transaction_count": len(frame),
        "amount_mean": float(np.mean(amounts)) if amounts.size else 0.0,
        "amount_median": float(np.median(amounts)) if amounts.size else 0.0,
        "amount_stddev": float(np.std(amounts)) if amounts.size else 0.0,
        "amount_p95": float(np.quantile(amounts, 0.95)) if amounts.size else 0.0,
        "counts_by_channel_status": grouped.to_dict(orient="records"),
    }
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fact", type=Path, default=Path("data/gold/fact_transactions.csv"))
    parser.add_argument("--output", type=Path, default=Path("data/gold/kpi_profile.json"))
    args = parser.parse_args()
    result = profile_transactions(args.fact, args.output)
    print(f"Pandas/NumPy profile for {result['transaction_count']:,} transactions written to {args.output.resolve()}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
