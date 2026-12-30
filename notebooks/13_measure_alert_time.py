# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Step 11: measure the time from file arrival to alert.
# Copies five one-day files, one at a time, into stream_incoming. A separate job with a file
# arrival trigger on that folder must exist. It runs 05_bronze, 06_silver and
# 11_streaming_alerts on "stream_" tables, so the time covers noticing the file,
# starting the job and all three tasks.
import time
from pyspark.sql import functions as F

base = "/Volumes/fraud_pipeline/landing/card_files"
alerts = "fraud_pipeline.gold.stream_fraud_alerts"
days = [f"2020-12-0{d}" for d in range(1, 6)]

# COMMAND ----------

# Prepare one small file per day from the December 2020 batch
for folder in ["stream_ready", "stream_incoming"]:
    dbutils.fs.mkdirs(f"{base}/{folder}")
december = spark.read.option("header", True).csv(f"{base}/incoming/card_2020_12.csv")
for day in days:
    tmp = f"{base}/_tmp/{day}"
    december.filter(F.col("trans_date_trans_time").startswith(day)).coalesce(1) \
        .write.mode("overwrite").option("header", True).csv(tmp)
    part = [f.path for f in dbutils.fs.ls(tmp) if f.name.startswith("part-")][0]
    dbutils.fs.mv(part, f"{base}/stream_ready/card_{day}.csv")
    dbutils.fs.rm(tmp, True)

# COMMAND ----------

def alert_count():
    return spark.table(alerts).count() if spark.catalog.tableExists(alerts) else 0


for day in days:
    before = alert_count()
    dbutils.fs.cp(f"{base}/stream_ready/card_{day}.csv", f"{base}/stream_incoming/card_{day}.csv")
    start = time.time()
    while alert_count() == before:
        assert time.time() - start < 600, f"No alert for {day} after 10 minutes"
        time.sleep(10)
    time.sleep(60)  # let the job finish before the next file

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE fraud_pipeline.ops.alert_times AS
SELECT to_date(trans_ts) AS trans_date, count(*) AS alerts, file_arrived_at,
  min(alerted_at) AS alerted_at,
  timestampdiff(SECOND, file_arrived_at, min(alerted_at)) AS seconds_to_alert
FROM {alerts} GROUP BY to_date(trans_ts), file_arrived_at""")
display(spark.table("fraud_pipeline.ops.alert_times").orderBy("trans_date"))
