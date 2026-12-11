"""Spark Structured Streaming Kafka consumer with checkpointed replay recovery."""

from __future__ import annotations

import argparse
from pathlib import Path


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="127.0.0.1:9092")
    parser.add_argument("--topic", default="banking.transactions")
    parser.add_argument("--starting-offsets", choices=("earliest", "latest"), default="earliest")
    parser.add_argument("--data-root", type=Path, default=Path("data"))
    parser.add_argument("--checkpoint", type=Path, default=Path("data/checkpoints/kafka_transactions"))
    args = parser.parse_args()
    try:
        from pyspark.sql import SparkSession
        from pyspark.sql.functions import (
            array,
            col,
            current_timestamp,
            date_format,
            from_json,
            lit,
            size,
            struct,
            to_json,
            trim,
            when,
        )
        from pyspark.sql.functions import filter as array_filter
        from pyspark.sql.types import StringType, StructField, StructType
    except ImportError as exc:
        raise SystemExit("Install Spark support with: python -m pip install -r requirements-spark.txt") from exc

    schema = StructType([StructField(name, StringType(), True) for name in (
        "transaction_id", "customer_id", "account_id", "transaction_type", "transaction_amount",
        "transaction_currency", "transaction_timestamp", "transaction_status", "source_channel",
        "merchant_id", "location", "reference_number",
    )])
    # Kafka source JARs must be resolved by spark-submit before the driver starts.
    # Supply org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.0 with --packages.
    spark = SparkSession.builder.appName("banking-kafka-structured-stream").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "true")
        .load()
    )
    parsed = kafka.select(
        col("key").cast("string").alias("kafka_key"),
        col("value").cast("string").alias("raw_value"),
        col("topic").alias("kafka_topic"), col("partition").alias("kafka_partition"), col("offset").alias("kafka_offset"),
    ).withColumn("event", from_json(col("raw_value"), schema))
    for field in schema.fieldNames():
        parsed = parsed.withColumn(field, col(f"event.{field}"))
    parsed = parsed.withColumn("_amount", col("transaction_amount").cast("decimal(18,2)"))
    errors = array_filter(array(
        when(col("transaction_id").isNull() | (trim(col("transaction_id")) == ""), lit("missing_transaction_id")),
        when(col("customer_id").isNull() | (trim(col("customer_id")) == ""), lit("missing_customer_id")),
        when(col("account_id").isNull() | (trim(col("account_id")) == ""), lit("missing_account_id")),
        when(col("_amount").isNull() | (col("_amount") <= 0), lit("invalid_transaction_amount")),
        when(col("transaction_status").isNull() | ~col("transaction_status").isin("SUCCESS", "FAILED", "PENDING"), lit("invalid_transaction_status")),
        when(col("transaction_type").isNull() | ~col("transaction_type").isin("PAYMENT", "WITHDRAWAL", "TRANSFER", "LOAN_PAYMENT"), lit("invalid_transaction_type")),
    ), lambda error: error.isNotNull())
    parsed = parsed.withColumn("_errors", errors)
    bronze_root = (args.data_root / "bronze" / "transactions").resolve()
    quarantine_root = (args.data_root / "quarantine" / "kafka" / "structured_stream").resolve()

    def save_batch(batch, batch_id: int):
        if batch.isEmpty():
            return
        stamped = batch.withColumn("ingested_at", current_timestamp()).withColumn("ingestion_date", date_format(current_timestamp(), "yyyy-MM-dd"))
        valid = stamped.where(col("_errors").isNull() | (size(col("_errors")) == 0))
        invalid = stamped.where(size(col("_errors")) > 0)
        valid_envelope = valid.select(to_json(struct(
            struct(*[col(name) for name in schema.fieldNames()]).alias("_record"),
            struct(lit("kafka").alias("source"), col("kafka_topic").alias("topic"), col("kafka_partition").alias("partition"), col("kafka_offset").alias("offset"), col("ingested_at").alias("ingested_at"), col("ingestion_date").alias("ingestion_date"), lit("transactions").alias("entity")).alias("_metadata"),
        )).alias("value"))
        # Deterministic batch paths make foreachBatch retries idempotent.
        valid_envelope.write.mode("overwrite").text(str(bronze_root / f"structured_batch_id={batch_id}"))
        invalid_envelope = invalid.select(to_json(struct(col("raw_value").alias("event"), col("_errors").alias("validation_errors"), col("kafka_topic").alias("topic"), col("kafka_partition").alias("partition"), col("kafka_offset").alias("offset"))).alias("value"))
        invalid_envelope.write.mode("overwrite").text(str(quarantine_root / f"structured_batch_id={batch_id}"))

    query = (
        parsed.writeStream.foreachBatch(save_batch)
        .option("checkpointLocation", str(args.checkpoint.resolve()))
        .queryName("banking_transactions_bronze")
        .start()
    )
    try:
        print(f"Consuming {args.topic} from {args.bootstrap_servers}; Ctrl+C stops the query. Checkpoint: {args.checkpoint}")
        query.awaitTermination()
    except KeyboardInterrupt:
        query.stop()
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
