"""Publish synthetic transaction CSV rows to an Apache Kafka topic."""

from __future__ import annotations

import argparse
import csv
import json
import os
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / ".env")


def latest_transactions() -> Path:
    candidates = sorted((ROOT / "data" / "raw" / "generated").rglob("transactions.csv"), key=lambda path: path.stat().st_mtime)
    if not candidates:
        raise FileNotFoundError("No generated transactions.csv found. Run scripts/run_local_pipeline.py first.")
    return candidates[-1]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=None)
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "banking.transactions"))
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--limit", type=int, default=0, help="0 publishes every input row")
    args = parser.parse_args()
    try:
        from kafka import KafkaProducer
    except ImportError as exc:
        raise SystemExit("Install streaming support with: python -m pip install -r requirements-streaming.txt") from exc

    source = args.input or latest_transactions()
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers.split(","),
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value, separators=(",", ":")).encode("utf-8"),
        acks="all",
        retries=10,
        max_in_flight_requests_per_connection=1,
    )
    sent = 0
    try:
        with source.open("r", encoding="utf-8", newline="") as handle:
            for row in csv.DictReader(handle):
                future = producer.send(args.topic, key=row.get("transaction_id", "unknown"), value=row)
                future.get(timeout=30)
                sent += 1
                if args.limit and sent >= args.limit:
                    break
        producer.flush(timeout=30)
    finally:
        producer.close(timeout=30)
    print(f"Published {sent:,} events to {args.topic} via {args.bootstrap_servers}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
