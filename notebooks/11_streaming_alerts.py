# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Step 11: raise alerts for new Silver rows as soon as they are loaded.
# Structured Streaming with availableNow: process what is new, then stop.
# Rules that need one transaction (R1, R4) or last month's category level (R5) run here.
# R2 and R3 need the card's history, so they run in 07_gold. Both write to the same table, and MERGE prevents repeats.
from pyspark.sql import functions as F

dbutils.widgets.text("prefix", "")
prefix = dbutils.widgets.get("prefix")

silver = f"fraud_pipeline.silver.{prefix}transactions"
alerts = f"fraud_pipeline.gold.{prefix}fraud_alerts"
rules = "fraud_pipeline.gold.fraud_rules"
checkpoint = f"/Volumes/fraud_pipeline/ops/checkpoints/{prefix}streaming_alerts"

spark.sql(f"""CREATE TABLE IF NOT EXISTS {alerts} (
  trans_num STRING, rule_id STRING, rule_version INT, rule_name STRING,
  card_id STRING, merchant STRING, amount DECIMAL(12,2), trans_ts TIMESTAMP,
  file_arrived_at TIMESTAMP, alerted_at TIMESTAMP)""")

# COMMAND ----------

def raise_alerts(df, batch_id):
    df.createOrReplaceTempView("new_transactions")
    df.sparkSession.sql(f"""
    MERGE INTO {alerts} t
    USING (
      SELECT n.*, r.rule_id, r.rule_version, r.rule_name
      FROM new_transactions n CROSS JOIN {rules} r
      LEFT JOIN fraud_pipeline.gold.category_monthly c
        ON c.category = n.category AND c.month = add_months(date_trunc('MONTH', n.trans_ts), -1)
      WHERE r.is_active AND CASE r.rule_id
        WHEN 'R1' THEN n.amount >= r.threshold
        WHEN 'R4' THEN (hour(n.trans_ts) >= 22 OR hour(n.trans_ts) < 4) AND n.amount >= r.threshold
        WHEN 'R5' THEN (hour(n.trans_ts) >= 22 OR hour(n.trans_ts) < 4) AND n.amount >= r.min_amount
                       AND n.amount >= r.threshold * c.p95_amount
        ELSE false END
    ) s
    ON t.trans_num = s.trans_num AND t.rule_id = s.rule_id AND t.rule_version = s.rule_version
    WHEN NOT MATCHED THEN INSERT
      (trans_num, rule_id, rule_version, rule_name, card_id, merchant, amount, trans_ts, file_arrived_at, alerted_at)
      VALUES (s.trans_num, s.rule_id, s.rule_version, s.rule_name, s.card_id, s.merchant, s.amount,
              s.trans_ts, s.file_arrived_at, current_timestamp())""").collect()


before = spark.table(alerts).count()
(
    spark.readStream.table(silver)
    .writeStream.foreachBatch(raise_alerts)
    .option("checkpointLocation", checkpoint)
    .trigger(availableNow=True)
    .start()
    .awaitTermination()
)
print("new alerts:", spark.table(alerts).count() - before)
