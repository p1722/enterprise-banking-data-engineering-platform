"""Create the project transaction topic with a configurable partition count."""

from __future__ import annotations

import argparse
import os

from dotenv import load_dotenv

load_dotenv()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "banking.transactions"))
    parser.add_argument("--partitions", type=int, default=int(os.getenv("KAFKA_PARTITIONS", "3")))
    parser.add_argument("--replication-factor", type=int, default=1)
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    args = parser.parse_args()
    try:
        from kafka.admin import KafkaAdminClient, NewTopic
    except ImportError as exc:
        raise SystemExit("Install streaming support with: python -m pip install -r requirements-streaming.txt") from exc
    admin = KafkaAdminClient(bootstrap_servers=args.bootstrap_servers.split(","), client_id="banking-topic-admin")
    try:
        existing = set(admin.list_topics())
        if args.topic not in existing:
            admin.create_topics([NewTopic(args.topic, num_partitions=args.partitions, replication_factor=args.replication_factor)])
            print(f"Created topic {args.topic} with {args.partitions} partition(s).")
        else:
            print(f"Topic {args.topic} already exists; offsets and data were left untouched.")
    finally:
        admin.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
