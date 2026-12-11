# Databricks notebook source
# Configure the cluster with managed-identity OAuth access to the ADLS account.
# Set the widget values in the notebook UI; no account keys belong in source.
dbutils.widgets.text("storage_account", "")
dbutils.widgets.text("filesystem", "banking-lake")

storage_account = dbutils.widgets.get("storage_account")
filesystem = dbutils.widgets.get("filesystem")
if not storage_account:
    raise ValueError("Provide the ADLS storage account name as a notebook widget")

root = f"abfss://{filesystem}@{storage_account}.dfs.core.windows.net"
bronze = spark.read.json(f"{root}/bronze/transactions")
transactions = bronze.select("_record.*", "_metadata.ingested_at")

from pyspark.sql import Window
from pyspark.sql.functions import col, current_timestamp, row_number, to_date, to_timestamp, when

typed = (
    transactions
    .withColumn("transaction_amount", col("transaction_amount").cast("decimal(18,2)"))
    .withColumn("transaction_timestamp", to_timestamp("transaction_timestamp"))
    .withColumn("transaction_date", to_date("transaction_timestamp"))
    .withColumn("processed_at", current_timestamp())
)
valid = typed.where(
    col("transaction_id").isNotNull()
    & col("customer_id").isNotNull()
    & col("account_id").isNotNull()
    & col("transaction_amount").isNotNull()
    & (col("transaction_amount") > 0)
    & col("transaction_status").isin("SUCCESS", "FAILED", "PENDING")
    & col("transaction_timestamp").isNotNull()
)
invalid = typed.join(valid.select("transaction_id").distinct(), "transaction_id", "left_anti")
window = Window.partitionBy("transaction_id").orderBy(col("ingested_at").desc())
silver = (
    valid.withColumn("row_num", row_number().over(window))
    .where(col("row_num") == 1)
    .drop("row_num", "ingested_at")
)

silver.write.format("delta").mode("overwrite").partitionBy("transaction_date").save(f"{root}/silver/transactions")
invalid.write.format("delta").mode("append").save(f"{root}/quarantine/transactions")

gold_daily = silver.groupBy("transaction_date").agg(
    __import__("pyspark.sql.functions", fromlist=["count"]).count("*").alias("transaction_count"),
    __import__("pyspark.sql.functions", fromlist=["sum"]).sum("transaction_amount").alias("total_amount"),
    __import__("pyspark.sql.functions", fromlist=["avg"]).avg("transaction_amount").alias("average_amount"),
)
gold_daily.write.format("delta").mode("overwrite").save(f"{root}/gold/daily_metrics")
