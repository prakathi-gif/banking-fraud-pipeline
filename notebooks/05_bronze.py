# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Step 4: Bronze. Load only new files from "incoming" with Auto Loader.
# Rows are kept as they arrived, including bad ones. Cleaning happens in Silver.
from pyspark.sql import functions as F

# Normal runs use the defaults. The speed test in notebook 10 uses its own folder and
# a table prefix, so it never touches the real tables.
dbutils.widgets.text("folder", "incoming")
dbutils.widgets.text("prefix", "")
prefix = dbutils.widgets.get("prefix")

incoming = f"/Volumes/fraud_pipeline/landing/card_files/{dbutils.widgets.get('folder')}"
progress = f"/Volumes/fraud_pipeline/ops/checkpoints/{prefix}bronze_transactions"
bronze = f"fraud_pipeline.bronze.{prefix}transactions"


def row_count():
    return spark.table(bronze).count() if spark.catalog.tableExists(bronze) else 0


def run_stream():
    stream = (
        spark.readStream.format("cloudFiles")                       # cloudFiles = Auto Loader
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", f"{progress}/schema")  # remembers the columns
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")  # accept new columns
        .option("header", True)
        .load(incoming)
        .select(
            "*",
            F.col("_metadata.file_name").alias("source_file"),
            F.col("_metadata.file_modification_time").alias("file_arrived_at"),
            F.current_timestamp().alias("loaded_at"),
        )
    )
    (
        stream.writeStream
        .option("checkpointLocation", f"{progress}/checkpoint")     # remembers the files
        .option("mergeSchema", True)
        .trigger(availableNow=True)                                 # load what is there, then stop
        .toTable(bronze)
        .awaitTermination()
    )


def load_bronze():
    before = row_count()
    # When a file has a new column, Auto Loader saves the new schema and stops with
    # UNKNOWN_FIELD_EXCEPTION. The next run then loads the file, so the job needs a retry.
    run_stream()
    after = row_count()
    print(f"rows before: {before} | rows added: {after - before} | rows now: {after}")

# COMMAND ----------

# Load any files not loaded before. Running this again with no new file adds 0 rows.
load_bronze()

# COMMAND ----------

# Check: rows per file, with arrival and load times
display(
    spark.table(bronze)
    .groupBy("source_file", "file_arrived_at", "loaded_at")
    .agg(F.count("*").alias("rows"), F.count_if(F.col("_rescued_data").isNotNull()).alias("rescued_rows"))
    .orderBy("source_file")
)
