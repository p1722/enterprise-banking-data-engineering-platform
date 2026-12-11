"""Optional PySpark Bronze → Silver → Gold job with Parquet/Delta output."""

from __future__ import annotations

import argparse
from pathlib import Path


def run_spark_job(data_root: Path, output_format: str = "parquet", master: str | None = None) -> dict[str, int]:
    try:
        from pyspark.sql import SparkSession, Window
        from pyspark.sql.functions import (
            array,
            avg,
            col,
            concat_ws,
            count,
            current_timestamp,
            lit,
            row_number,
            to_date,
            to_timestamp,
            trim,
            when,
        )
        from pyspark.sql.functions import filter as array_filter
        from pyspark.sql.functions import sum as sum_
    except ImportError as exc:
        raise RuntimeError("Install Spark support with: python -m pip install -r requirements-spark.txt") from exc

    builder = SparkSession.builder.appName("enterprise-banking-medallion")
    if master:
        builder = builder.master(master)
    if output_format == "delta":
        try:
            from delta import configure_spark_with_delta_pip
        except ImportError as exc:
            raise RuntimeError("Delta output needs requirements-spark.txt (delta-spark).") from exc
        builder = (
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        )
        spark = configure_spark_with_delta_pip(builder).getOrCreate()
    else:
        spark = builder.getOrCreate()

    data_root = data_root.resolve()
    bronze = data_root / "bronze"
    silver = data_root / "silver" / "spark"
    gold = data_root / "gold" / "spark"
    quarantine = data_root / "quarantine" / "spark"
    source_path = bronze / "transactions"
    if not source_path.exists():
        spark.stop()
        raise FileNotFoundError(f"No Bronze transactions found at {source_path}")

    def read_ids(entity: str, field: str, alias: str):
        path = bronze / entity
        frame = spark.read.option("recursiveFileLookup", "true").json(str(path))
        return frame.select(col(f"_record.{field}").alias(field)).where(col(field).isNotNull()).distinct().withColumn(alias, lit(True))

    try:
        raw = spark.read.option("recursiveFileLookup", "true").json(str(source_path))
        rows = raw.select("_record.*", col("_metadata.ingested_at").alias("_ingested_at"))
        rows = rows.withColumn("_amount", col("transaction_amount").cast("decimal(18,2)"))
        rows = rows.withColumn("_event_time", to_timestamp(col("transaction_timestamp")))
        rows = rows.join(read_ids("customers", "customer_id", "_customer_found"), "customer_id", "left")
        rows = rows.join(read_ids("accounts", "account_id", "_account_found"), "account_id", "left")
        rows = rows.join(read_ids("merchants", "merchant_id", "_merchant_found"), "merchant_id", "left")

        failures = array_filter(array(
            when(col("transaction_id").isNull() | (trim(col("transaction_id")) == ""), lit("missing_transaction_id")),
            when(col("customer_id").isNull(), lit("missing_customer_id")),
            when(col("account_id").isNull(), lit("missing_account_id")),
            when(col("_customer_found").isNull(), lit("unknown_customer_id")),
            when(col("_account_found").isNull(), lit("unknown_account_id")),
            when((col("merchant_id").isNotNull()) & (trim(col("merchant_id")) != "") & col("_merchant_found").isNull(), lit("unknown_merchant_id")),
            when(col("_amount").isNull() | (col("_amount") <= 0), lit("invalid_transaction_amount")),
            when(col("transaction_status").isNull() | ~col("transaction_status").isin("SUCCESS", "FAILED", "PENDING"), lit("invalid_transaction_status")),
            when(col("transaction_type").isNull() | ~col("transaction_type").isin("PAYMENT", "WITHDRAWAL", "TRANSFER", "LOAN_PAYMENT"), lit("invalid_transaction_type")),
            when(col("_event_time").isNull(), lit("invalid_transaction_timestamp")),
        ), lambda error: error.isNotNull())
        rows = rows.withColumn("_validation_errors", failures).withColumn("_error_text", concat_ws("|", col("_validation_errors")))
        window = Window.partitionBy("transaction_id").orderBy(col("_ingested_at").desc())
        rows = rows.withColumn("_duplicate_rank", row_number().over(window))
        valid = rows.where((col("_error_text") == "") & (col("_duplicate_rank") == 1))
        rejected = rows.where((col("_error_text") != "") | (col("_duplicate_rank") > 1))
        clean = (
            valid.withColumn("transaction_amount", col("_amount"))
            .withColumn("transaction_timestamp", col("_event_time"))
            .withColumn("transaction_date", to_date(col("_event_time")))
            .withColumn("processed_at", current_timestamp())
            .drop("_amount", "_event_time", "_ingested_at", "_customer_found", "_account_found", "_merchant_found", "_validation_errors", "_error_text", "_duplicate_rank")
        )

        writer = clean.write.mode("overwrite").partitionBy("transaction_date")
        writer = writer.format(output_format)
        writer.save(str(silver / "transactions"))
        rejected.write.mode("overwrite").format("parquet").save(str(quarantine / "transactions"))
        daily = clean.groupBy("transaction_date").agg(
            count("*").alias("transaction_count"),
            sum_("transaction_amount").alias("total_amount"),
            avg("transaction_amount").alias("average_amount"),
            sum_(when(col("transaction_status") == "SUCCESS", 1).otherwise(0)).alias("successful_count"),
            sum_(when(col("transaction_status") == "FAILED", 1).otherwise(0)).alias("failed_count"),
        )
        daily_writer = daily.write.mode("overwrite").format(output_format)
        daily_writer.save(str(gold / "daily_metrics"))
        result = {"silver_rows": clean.count(), "quarantined_rows": rejected.count(), "daily_buckets": daily.count()}
        return result
    finally:
        spark.stop()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path, default=Path("data"))
    parser.add_argument("--format", choices=("parquet", "delta"), default="parquet")
    parser.add_argument("--master", default=None, help="For example local[*] or spark://localhost:7077")
    args = parser.parse_args()
    result = run_spark_job(args.data_root, args.format, args.master)
    print(f"Spark job completed: {result}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
