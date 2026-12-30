# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Step 7, part 1: choose rule limits using earlier data only (2019-01 to 2020-06).
# The later data (2020-07 to 2020-12) is never read here. Notebook 09 tests on it.
# Only notebooks 08 and 09 read the correct answers (silver.fraud_labels).
from pyspark.sql import functions as F

SPLIT = "2020-07-01"
rules = "fraud_pipeline.gold.fraud_rules"
features = "fraud_pipeline.gold.transaction_features"
labels = "fraud_pipeline.silver.fraud_labels"
search_table = "fraud_pipeline.ops.rule_search"

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW tuning AS
SELECT f.*, l.is_fraud, (f.trans_hour >= 22 OR f.trans_hour < 4) AS is_night
FROM {features} f JOIN {labels} l USING (trans_num)
WHERE f.trans_ts < '{SPLIT}'""")

# COMMAND ----------

# Try many limits for each rule, on the tuning period only
conditions = {
    "R1": "amount >= g.threshold",
    "R2": "trans_count_30d >= 5 AND amount >= g.min_amount AND amount >= g.threshold * avg_amount_30d",
    "R3": "trans_count_1h >= g.threshold",
    "R4": "is_night AND amount >= g.threshold",
}
grid = (
    [("R1", float(t), 0.0) for t in range(100, 2001, 50)]
    + [("R2", float(t), float(m)) for t in range(2, 16) for m in (50, 100, 200, 300, 500, 700)]
    + [("R3", float(t), 0.0) for t in range(2, 9)]
    + [("R4", float(t), 0.0) for t in range(50, 1501, 50)]
)
spark.createDataFrame(grid, "rule_id STRING, threshold DOUBLE, min_amount DOUBLE").createOrReplaceTempView("grid")
case = " ".join(f"WHEN '{r}' THEN {c}" for r, c in conditions.items())

spark.sql(f"""
CREATE OR REPLACE TABLE {search_table} AS
WITH total AS (SELECT sum(is_fraud) AS frauds FROM tuning),
hits AS (
  SELECT g.rule_id, g.threshold, g.min_amount, count(*) AS alerts, sum(t.is_fraud) AS caught
  FROM tuning t CROSS JOIN grid g
  WHERE CASE g.rule_id {case} END
  GROUP BY ALL)
SELECT rule_id, threshold, min_amount, alerts, caught,
  round(caught / alerts, 4) AS precision, round(caught / frauds, 4) AS recall,
  round(2 * caught / (alerts + frauds), 4) AS f1
FROM hits CROSS JOIN total""")

best = spark.sql(f"""SELECT * FROM {search_table}
  QUALIFY row_number() OVER (PARTITION BY rule_id ORDER BY f1 DESC, threshold) = 1 ORDER BY rule_id""")
display(best)

# COMMAND ----------

# Rules can overlap, so test every combination of the best limits, again by F1
from itertools import combinations

best_rows = {r["rule_id"]: r for r in best.collect()}
def as_sql(r):
    return (conditions[r].replace("g.threshold", str(best_rows[r]["threshold"]))
                         .replace("g.min_amount", str(best_rows[r]["min_amount"])))

combos = [c for n in range(1, 5) for c in combinations(sorted(best_rows), n)]
aggs = [F.sum("is_fraud").alias("frauds")]
for c in combos:
    hit = F.coalesce(F.expr(" OR ".join(f"({as_sql(r)})" for r in c)), F.lit(False))
    aggs += [F.count_if(hit).alias("a_" + "_".join(c)), F.count_if(hit & (F.col("is_fraud") == 1)).alias("c_" + "_".join(c))]
t = spark.table("tuning").agg(*aggs).first()

result = []
for c in combos:
    k = "_".join(c)
    a, caught = t["a_" + k], t["c_" + k]
    result.append((" + ".join(c), a, caught, round(caught / a, 4), round(caught / t["frauds"], 4),
                   round(2 * caught / (a + t["frauds"]), 4)))
combo_df = spark.createDataFrame(result, "rules STRING, alerts BIGINT, caught BIGINT, precision DOUBLE, recall DOUBLE, f1 DOUBLE")
combo_df.write.mode("overwrite").saveAsTable("fraud_pipeline.ops.rule_combinations")
display(combo_df.orderBy(F.desc("f1")))

# Best F1. If two combinations are equal, prefer the one with fewer rules.
chosen = sorted(result, key=lambda r: (-r[5], len(r[0])))[0][0].split(" + ")
print("chosen for version 2:", chosen)

# COMMAND ----------

# Save the chosen limits as version 2 and switch version 1 off. Version 1 is kept for old alerts.
for r in chosen:
    b = best_rows[r]
    spark.sql(f"""
    MERGE INTO {rules} t
    USING (SELECT rule_id, 2 AS rule_version, rule_name, {b['threshold']}D AS threshold,
                  {b['min_amount']}D AS min_amount, description
           FROM {rules} WHERE rule_id = '{r}' AND rule_version = 1) s
    ON t.rule_id = s.rule_id AND t.rule_version = s.rule_version
    WHEN NOT MATCHED THEN INSERT
      (rule_id, rule_version, rule_name, threshold, min_amount, description, is_active, created_at)
      VALUES (s.rule_id, s.rule_version, s.rule_name, s.threshold, s.min_amount, s.description, true, current_timestamp())""")
spark.sql(f"UPDATE {rules} SET is_active = false WHERE rule_version = 1 AND is_active")
display(spark.table(rules).orderBy("rule_id", "rule_version"))
