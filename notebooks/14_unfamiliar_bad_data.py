# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Extra test: seven kinds of bad data that the main generator does not create.
# Uses separate "extra_" tables and a separate folder, and runs the real 05 and 06 notebooks.
from pyspark.sql import functions as F

base = "/Volumes/fraud_pipeline/landing/card_files"
P, folder = "extra_", "extra_incoming"
EXPECTED = {
    "text_in_amount": "invalid_amount",
    "zero_amount": "zero_amount",
    "broken_date": "invalid_time",
    "future_date": "implausible_time",
    "short_card_number": "invalid_card",
    "missing_id": "missing_trans_num",
    "changed_copy": "conflicting_duplicate",  # same ID sent again with a different amount
}

def clear():
    for t in [f"bronze.{P}transactions", f"silver.{P}transactions", f"silver.{P}fraud_labels",
              f"silver.{P}quarantine", f"ops.{P}silver_run_log"]:
        spark.sql(f"DROP TABLE IF EXISTS fraud_pipeline.{t}")
    for c in ["bronze", "silver"]:
        dbutils.fs.rm(f"/Volumes/fraud_pipeline/ops/checkpoints/{P}{c}_transactions", True)
    dbutils.fs.rm(f"{base}/{folder}", True)

# COMMAND ----------

clear()
clean = spark.read.option("header", True).csv(f"{base}/clean_batches/batch_month=2019_02")
bucket = F.pmod(F.xxhash64(F.lit("extra"), F.col("trans_num")), F.lit(1000))
issue = F.lit("none")
for i, name in enumerate(EXPECTED):  # about 0.3% of rows for each problem
    issue = F.when(bucket.between(i * 3, i * 3 + 2), name).otherwise(issue)
marked = clean.withColumn("issue", issue)
added = {r["issue"]: r["count"] for r in marked.groupBy("issue").count().collect()}

def damage(column, changes):
    c = F.col(column)
    for name, value in changes.items():
        c = F.when(F.col("issue") == name, value).otherwise(c)
    return c

bad = (
    marked.withColumn("amt", damage("amt", {"text_in_amount": F.concat("amt", F.lit(" USD")), "zero_amount": F.lit("0.00")}))
    .withColumn("trans_date_trans_time", damage("trans_date_trans_time", {
        "broken_date": F.lit("2019-13-45 10:00:00"), "future_date": F.lit("2099-01-01 10:00:00")}))
    .withColumn("cc_num", damage("cc_num", {"short_card_number": F.lit("1234")}))
    .withColumn("trans_num", damage("trans_num", {"missing_id": F.lit(None)}))
)
changed = bad.filter("issue = 'changed_copy'").withColumn("amt", (F.col("amt").cast("decimal(12,2)") + 10).cast("string"))
bad.drop("issue").coalesce(1).write.option("header", True).csv(f"{base}/{folder}/first")
dbutils.notebook.run("./05_bronze", 600, {"prefix": P, "folder": folder})
dbutils.notebook.run("./06_silver", 600, {"prefix": P})
changed.drop("issue").coalesce(1).write.option("header", True).csv(f"{base}/{folder}/second")
dbutils.notebook.run("./05_bronze", 600, {"prefix": P, "folder": folder})
dbutils.notebook.run("./06_silver", 600, {"prefix": P})

# COMMAND ----------

caught = {r["reason"]: r["count"] for r in
          spark.table(f"fraud_pipeline.silver.{P}quarantine").groupBy("reason").count().collect()}
rows = [(name, reason, added.get(name, 0), caught.pop(reason, 0)) for name, reason in EXPECTED.items()]
rows += [("not expected", reason, 0, n) for reason, n in caught.items()]
good = spark.table(f"fraud_pipeline.silver.{P}transactions").count()
rows.append(("good rows loaded", "none", added["none"] + added["changed_copy"], good))
result = spark.createDataFrame(rows, "problem STRING, reason STRING, added BIGINT, caught BIGINT")
result.write.mode("overwrite").saveAsTable("fraud_pipeline.ops.unfamiliar_bad_data")
display(result)
clear()

failed = [r for r in rows if r[2] != r[3]]
assert not failed, f"Not handled correctly: {failed}"
