# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Step 2, part C: bad-data generator.
# Takes a clean monthly batch, damages some rows on purpose, writes the file to
# "incoming", and logs exactly how many rows it damaged.

from pyspark.sql import functions as F

base = "/Volumes/fraud_pipeline/landing/card_files"
clean = f"{base}/clean_batches"
incoming = f"{base}/incoming"
log_table = "fraud_pipeline.ops.bad_data_log"

LATE_MONTHS = ["2019_06", "2020_03"]   # part of these months arrives in a later file
NEW_COLUMN_FROM = "2020_07"            # files from this month on have an extra column

# What the pipeline should do with each kind of row
EXPECTED = {
    "missing_card": "quarantine",
    "missing_amount": "quarantine",
    "negative_amount": "quarantine",
    "duplicate": "remove_extra_copy",
    "late": "load_normally",
    "new_column": "load_normally",
}

dbutils.fs.mkdirs(incoming)

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {log_table} (
  file_name STRING, issue STRING, row_count BIGINT,
  expected_result STRING, logged_at TIMESTAMP
) COMMENT 'How many rows the generator damaged on purpose, per file and issue'
""")

# COMMAND ----------

# Check the original data first. If it already had these problems,
# "bad rows added" and "bad rows caught" could never match.
orig = spark.read.option("header", True).csv(clean)

baseline = orig.agg(
    F.count("*").alias("total_rows"),
    (F.count("*") - F.countDistinct("trans_num")).alias("repeated_trans_num"),
    F.count_if(F.col("cc_num").isNull()).alias("missing_card"),
    F.count_if(F.col("amt").isNull()).alias("missing_amount"),
    F.count_if(F.expr("try_cast(amt AS DOUBLE) <= 0")).alias("zero_or_negative_amount"),
)
display(baseline)

b = baseline.first()
problems = {c: b[c] for c in baseline.columns if c != "total_rows" and b[c] != 0}
assert not problems, f"Original data already has problems: {problems}"
print("Original data is clean for these checks")

# COMMAND ----------

def pick_issues(month):
    """Give each row at most one issue. The choice depends only on trans_num,
    so rerunning the generator picks exactly the same rows."""
    df = spark.read.option("header", True).csv(f"{clean}/batch_month={month}")
    bucket = F.pmod(F.xxhash64(F.lit("v1"), F.col("trans_num")), F.lit(10000))
    is_late = F.lit(month in LATE_MONTHS) & bucket.between(200, 699)
    df = df.withColumn(
        "issue",
        F.when(bucket < 30, "missing_card")        # about 0.3%
         .when(bucket < 60, "missing_amount")      # about 0.3%
         .when(bucket < 100, "negative_amount")    # about 0.4%
         .when(bucket < 200, "duplicate")          # about 1%
         .when(is_late, "late")                    # about 5%, late months only
         .otherwise("none"),
    )
    if month >= NEW_COLUMN_FROM:
        df = df.withColumn(
            "channel", F.when(F.col("category").endswith("_net"), "online").otherwise("in_store")
        )
    return df


def write_one_file(df, file_name):
    """Write to a temporary folder, then move the finished file into incoming,
    so the pipeline never sees a half-written file."""
    tmp = f"{base}/_tmp/{file_name}"
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(tmp)
    part = [f.path for f in dbutils.fs.ls(tmp) if f.name.startswith("part-")][0]
    target = f"{incoming}/{file_name}"
    dbutils.fs.rm(target)
    dbutils.fs.mv(part, target)
    dbutils.fs.rm(tmp, True)


def save_log(file_name, counts):
    """Replace this file's log rows, so a rerun does not count them twice."""
    spark.sql(f"DELETE FROM {log_table} WHERE file_name = '{file_name}'")
    rows = [(file_name, issue, int(n), EXPECTED[issue]) for issue, n in counts.items()]
    if rows:
        (spark.createDataFrame(rows, "file_name STRING, issue STRING, row_count BIGINT, expected_result STRING")
         .withColumn("logged_at", F.current_timestamp())
         .write.mode("append").saveAsTable(log_table))


def release_batch(month):
    """Create the normal file for one month."""
    file_name = f"card_{month}.csv"
    df = pick_issues(month).filter("issue <> 'late'")
    counts = {r["issue"]: r["count"] for r in df.groupBy("issue").count().collect()}
    clean_rows = counts.pop("none", 0)
    total = clean_rows + sum(counts.values()) + counts.get("duplicate", 0)

    damaged = (
        df.withColumn("cc_num", F.when(F.col("issue") != "missing_card", F.col("cc_num")))
          .withColumn("amt", F.when(F.col("issue") == "missing_amount", None)
                              .when(F.col("issue") == "negative_amount", F.concat(F.lit("-"), F.col("amt")))
                              .otherwise(F.col("amt")))
    )
    extra_copies = damaged.filter("issue = 'duplicate'")
    write_one_file(damaged.unionByName(extra_copies).drop("issue"), file_name)

    if month >= NEW_COLUMN_FROM:
        counts["new_column"] = total
    save_log(file_name, counts)
    print(f"{file_name}: {total} rows written | issues: {counts}")


def release_late(month):
    """Create the late file for a month. Run this after the next month's file."""
    file_name = f"card_{month}_late.csv"
    df = pick_issues(month).filter("issue = 'late'")
    n = df.count()
    assert n > 0, f"{month} is not a late month"
    write_one_file(df.drop("issue"), file_name)
    save_log(file_name, {"late": n})
    print(f"{file_name}: {n} late rows written")

# COMMAND ----------

# Choose what to release, for example "2019_02" or "2019_06_late".
# Several can be given with commas: "2019_03,2019_04"
dbutils.widgets.text("release", "2019_01")
releases = [r.strip() for r in dbutils.widgets.get("release").split(",") if r.strip()]

for r in releases:
    if r.endswith("_late"):
        release_late(r.removesuffix("_late"))
    else:
        release_batch(r)

# COMMAND ----------

# Check: count the problems in each finished file and compare with the log
def check_file(r):
    file_name = f"card_{r}.csv"
    f = spark.read.option("header", True).csv(f"{incoming}/{file_name}")
    found = f.agg(
        F.count("*").alias("total_rows"),
        F.count_if(F.col("cc_num").isNull()).alias("missing_card"),
        F.count_if(F.col("amt").isNull()).alias("missing_amount"),
        F.count_if(F.expr("try_cast(amt AS DOUBLE) < 0")).alias("negative_amount"),
        (F.count("*") - F.countDistinct("trans_num")).alias("duplicate"),
    ).first().asDict()
    logged = {x["issue"]: x["row_count"] for x in
              spark.table(log_table).filter(F.col("file_name") == file_name).collect()}
    issues = ["missing_card", "missing_amount", "negative_amount", "duplicate"]
    match = all(logged.get(i, 0) == found[i] for i in issues)
    print(file_name, "| found:", found, "| logged:", logged, "| match:", match)
    assert match, f"{file_name}: the log does not match the file"
    return {"file": file_name, "rows": found["total_rows"], "logged": logged, "match": match}


results = [check_file(r) for r in releases]

# COMMAND ----------

import json
dbutils.notebook.exit(json.dumps(results))
