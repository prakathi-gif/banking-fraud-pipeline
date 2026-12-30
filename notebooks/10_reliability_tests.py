# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Step 8: prove the pipeline is reliable. Results are saved in ops.reliability_results.
import time
from pyspark.sql import functions as F

base = "/Volumes/fraud_pipeline/landing/card_files"
checkpoints = "/Volumes/fraud_pipeline/ops/checkpoints"
results = []

def record(test, detail, expected, actual):
    ok = None if expected is None else str(expected) == str(actual)
    results.append((test, detail, None if expected is None else str(expected), str(actual), ok))
    print(test, "|", detail, "| expected:", expected, "| actual:", actual, "| passed:", ok)

def count(table, where="true"):
    return spark.table(table).filter(where).count()

SILVER = "fraud_pipeline.silver.transactions"
BRONZE = "fraud_pipeline.bronze.transactions"
QUARANTINE = "fraud_pipeline.silver.quarantine"

# COMMAND ----------

# Test 1: rerun everything. No new file has arrived, and all Bronze rows are sent to Silver again.
b0, s0, q0 = count(BRONZE), count(SILVER), count(QUARANTINE)
dbutils.notebook.run("./05_bronze", 600)
dbutils.notebook.run("./06_silver", 900, {"replay_test": "yes"})
record("1 rerun", "rows added to Bronze", 0, count(BRONZE) - b0)
record("1 rerun", "rows added to Silver after replaying all Bronze rows", 0, count(SILVER) - s0)
record("1 rerun", "rows added to quarantine", 0, count(QUARANTINE) - q0)

# COMMAND ----------

# Test 2: bad rows added and bad rows caught, for every file and issue
spark.sql(f"""
CREATE OR REPLACE TABLE fraud_pipeline.ops.added_vs_caught AS
WITH caught AS (
  SELECT source_file AS file_name, reason AS issue, count(*) AS caught FROM {QUARANTINE} GROUP BY ALL
  UNION ALL
  SELECT source_file, 'duplicate', count(*) - count(DISTINCT trans_num) FROM {BRONZE} GROUP BY source_file
  UNION ALL
  SELECT source_file, 'late', count(*) FROM {SILVER} WHERE source_file LIKE '%late%' GROUP BY source_file),
added AS (SELECT file_name, issue, row_count AS added FROM fraud_pipeline.ops.bad_data_log WHERE issue <> 'new_column')
SELECT coalesce(a.file_name, c.file_name) AS file_name, coalesce(a.issue, c.issue) AS issue,
       coalesce(added, 0) AS added, coalesce(caught, 0) AS caught
FROM added a FULL JOIN caught c ON a.file_name = c.file_name AND a.issue = c.issue
WHERE coalesce(added, 0) + coalesce(caught, 0) > 0""")
for r in spark.sql("""SELECT issue, sum(added) a, sum(caught) c, count_if(added <> caught) bad_files
                      FROM fraud_pipeline.ops.added_vs_caught GROUP BY issue ORDER BY issue""").collect():
    record("2 added vs caught", r["issue"], r["a"], r["c"])
    record("2 added vs caught", f"{r['issue']}: files that do not match", 0, r["bad_files"])

# COMMAND ----------

# Test 3: repair the quarantined rows of January 2019 and send them through the normal pipeline.
# The bank "resends" them as a new file, using the original values we kept in clean_batches.
fixed_name = "card_2019_01_fixed.csv"
bad_ids = spark.table(QUARANTINE).filter("source_file = 'card_2019_01.csv'").select("trans_num")
fixed = spark.read.option("header", True).csv(f"{base}/clean_batches/batch_month=2019_01").join(bad_ids, "trans_num", "left_semi")
original_cols = spark.read.option("header", True).csv(f"{base}/clean_batches/batch_month=2019_01").columns
n_fixed = fixed.count()

if fixed_name not in [f.name for f in dbutils.fs.ls(f"{base}/incoming")]:
    tmp = f"{base}/_tmp/{fixed_name}"
    fixed.select(*original_cols).coalesce(1).write.mode("overwrite").option("header", True).csv(tmp)
    part = [f.path for f in dbutils.fs.ls(tmp) if f.name.startswith("part-")][0]
    dbutils.fs.mv(part, f"{base}/incoming/{fixed_name}")
    dbutils.fs.rm(tmp, True)

s0 = count(SILVER)
dbutils.notebook.run("./05_bronze", 600)
dbutils.notebook.run("./06_silver", 600)
record("3 replay fixed rows", "repaired rows added to Silver", n_fixed, count(SILVER) - s0)
record("3 replay fixed rows", "January quarantine rows marked fixed", n_fixed,
       count(QUARANTINE, "source_file = 'card_2019_01.csv' AND status = 'fixed'"))
record("3 replay fixed rows", "January rows in Silver, compared with the original data",
       spark.read.option("header", True).csv(f"{base}/clean_batches/batch_month=2019_01").count(),
       count(SILVER, "trans_ts >= '2019-01-01' AND trans_ts < '2019-02-01'"))

# COMMAND ----------

# Test 4: time to load one new month, compared with reloading everything.
# Uses separate "bench_" tables and folder, and runs the same notebooks as the real pipeline.
P, folder = "bench_", "bench_incoming"

def clear_tables():
    for t in [f"bronze.{P}transactions", f"silver.{P}transactions", f"silver.{P}fraud_labels",
              f"silver.{P}quarantine", f"ops.{P}silver_run_log"]:
        spark.sql(f"DROP TABLE IF EXISTS fraud_pipeline.{t}")
    for c in ["bronze", "silver"]:
        dbutils.fs.rm(f"{checkpoints}/{P}{c}_transactions", True)

def load():
    start = time.time()
    dbutils.notebook.run("./05_bronze", 900, {"prefix": P, "folder": folder})
    dbutils.notebook.run("./06_silver", 900, {"prefix": P})
    return round(time.time() - start, 1)

def add_file(name):
    dbutils.fs.cp(f"{base}/incoming/{name}", f"{base}/{folder}/{name}")

last = ["card_2020_10.csv", "card_2020_11.csv", "card_2020_12.csv"]
files = sorted(f.name for f in dbutils.fs.ls(f"{base}/incoming") if not f.name.endswith("_fixed.csv"))

clear_tables()
dbutils.fs.rm(f"{base}/{folder}", True)
for f in files:
    if f not in last:
        add_file(f)
load()

times = []
for f in last:
    add_file(f)
    t = load()
    times.append(("one new month", f, t))
for i in (1, 2, 3):
    clear_tables()
    times.append(("full reload", f"attempt {i}, {len(files)} files", load()))
record("4 speed", "rows in Silver after a full reload", count(SILVER, "source_file NOT LIKE '%fixed%'"),
       count(f"fraud_pipeline.silver.{P}transactions"))
clear_tables()
dbutils.fs.rm(f"{base}/{folder}", True)

(spark.createDataFrame(times, "load_type STRING, detail STRING, seconds DOUBLE")
 .write.mode("overwrite").saveAsTable("fraud_pipeline.ops.load_times"))

# COMMAND ----------

(spark.createDataFrame(results, "test STRING, detail STRING, expected STRING, actual STRING, passed BOOLEAN")
 .withColumn("tested_at", F.current_timestamp())
 .write.mode("overwrite").saveAsTable("fraud_pipeline.ops.reliability_results"))
failed = [r for r in results if r[4] is False]
assert not failed, f"Tests failed: {failed}"
print("All reliability tests passed")
