"""Consume Kafka events to Bronze with at-least-once, offset-aware recovery."""

from __future__ import annotations

import argparse
import json
import os
from datetime import UTC, datetime
from pathlib import Path

from dotenv import load_dotenv

from src.quality.rules import validate_transaction

ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / ".env")


def _json_line(handle, value: dict) -> None:
    handle.write(json.dumps(value, separators=(",", ":"), ensure_ascii=False) + "\n")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "banking.transactions"))
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--group-id", default=os.getenv("KAFKA_CONSUMER_GROUP", "banking-bronze-consumer"))
    parser.add_argument("--max-messages", type=int, default=0, help="0 consumes until interrupted")
    parser.add_argument("--batch-size", type=int, default=250)
    parser.add_argument("--data-root", type=Path, default=Path("data"))
    args = parser.parse_args()
    try:
        from kafka import KafkaConsumer
    except ImportError as exc:
        raise SystemExit("Install streaming support with: python -m pip install -r requirements-streaming.txt") from exc

    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap_servers.split(","),
        group_id=args.group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        consumer_timeout_ms=1000,
        max_poll_records=args.batch_size,
    )
    processed = rejected = 0
    data_root = args.data_root
    try:
        while not args.max_messages or processed + rejected < args.max_messages:
            records = consumer.poll(timeout_ms=1000, max_records=args.batch_size)
            if not records:
                if args.max_messages:
                    break
                continue
            now = datetime.now(UTC)
            partition_dir = data_root / "bronze" / "transactions" / f"ingest_date={now:%Y-%m-%d}"
            partition_dir.mkdir(parents=True, exist_ok=True)
            valid_path = partition_dir / f"kafka-{args.topic.replace('.', '-')}.jsonl"
            invalid_path = data_root / "quarantine" / "kafka" / f"invalid-{now:%Y-%m-%d}.jsonl"
            invalid_path.parent.mkdir(parents=True, exist_ok=True)
            last_offset = None
            with valid_path.open("a", encoding="utf-8") as valid_handle, invalid_path.open("a", encoding="utf-8") as invalid_handle:
                for topic_partition, messages in records.items():
                    for message in messages:
                        row = message.value
                        errors = validate_transaction({key: "" if value is None else str(value) for key, value in row.items()}) if isinstance(row, dict) else ["event_not_object"]
                        metadata = {
                            "source": "kafka",
                            "topic": message.topic,
                            "partition": message.partition,
                            "offset": message.offset,
                            "ingested_at": now.isoformat(timespec="seconds"),
                            "ingestion_date": f"{now:%Y-%m-%d}",
                            "entity": "transactions",
                        }
                        if errors:
                            _json_line(invalid_handle, {"event": row, "metadata": metadata, "validation_errors": errors})
                            rejected += 1
                        else:
                            _json_line(valid_handle, {"_record": row, "_metadata": metadata})
                            processed += 1
                        last_offset = (topic_partition, message.offset + 1)
                valid_handle.flush()
                invalid_handle.flush()
                os.fsync(valid_handle.fileno())
                os.fsync(invalid_handle.fileno())
            if last_offset is not None:
                consumer.commit()
            if args.max_messages and processed + rejected >= args.max_messages:
                break
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
    print(f"Kafka consumption ended: {processed:,} valid event(s) written to Bronze, {rejected:,} invalid event(s) quarantined.")
    print("Offsets are committed after file flush; a crash can replay a written batch, so Silver deduplicates transaction IDs.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
