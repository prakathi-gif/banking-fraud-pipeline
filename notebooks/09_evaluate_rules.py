# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Step 7, part 2: measure the stored alerts against the correct answers.
# Run 07_gold after 08_choose_rules and before this notebook.
#   Precision = of the transactions we flagged, how many were fraud
#   Recall    = of all the fraud, how much we flagged
from pyspark.sql import functions as F

spark.sql("""
CREATE OR REPLACE TABLE fraud_pipeline.ops.rule_test_results AS
WITH tx AS (
  SELECT s.trans_num, l.is_fraud,
         CASE WHEN s.trans_ts < '2020-07-01' THEN 'tuning' ELSE 'test' END AS period
  FROM fraud_pipeline.silver.transactions s JOIN fraud_pipeline.silver.fraud_labels l USING (trans_num)),
totals AS (SELECT period, sum(is_fraud) AS frauds FROM tx GROUP BY period),
flagged AS (
  SELECT DISTINCT trans_num, rule_version, rule_id FROM fraud_pipeline.gold.fraud_alerts
  UNION
  SELECT DISTINCT trans_num, rule_version, 'ALL RULES' FROM fraud_pipeline.gold.fraud_alerts)
SELECT tx.period, f.rule_version, f.rule_id, count(*) AS flagged, sum(tx.is_fraud) AS fraud_caught,
  any_value(t.frauds) AS total_fraud,
  round(sum(tx.is_fraud) / count(*), 4) AS precision,
  round(sum(tx.is_fraud) / any_value(t.frauds), 4) AS recall
FROM flagged f JOIN tx USING (trans_num) JOIN totals t ON t.period = tx.period
GROUP BY tx.period, f.rule_version, f.rule_id""")

display(spark.table("fraud_pipeline.ops.rule_test_results").orderBy(F.desc("period"), "rule_version", "rule_id"))

# COMMAND ----------

# Does anything look too good? Look for patterns that come from how the fake data was made.
spark.sql("""
CREATE OR REPLACE TABLE fraud_pipeline.ops.rule_sanity_checks AS
WITH tx AS (
  SELECT f.*, l.is_fraud, count(*) OVER (PARTITION BY f.card_id) AS card_total
  FROM fraud_pipeline.gold.transaction_features f JOIN fraud_pipeline.silver.fraud_labels l USING (trans_num))
SELECT 'cards with under 20 transactions' AS pattern, count(*) AS transactions, sum(is_fraud) AS fraud,
       round(avg(is_fraud), 4) AS fraud_share FROM tx WHERE card_total < 20
UNION ALL SELECT 'all other cards', count(*), sum(is_fraud), round(avg(is_fraud), 4) FROM tx WHERE card_total >= 20
UNION ALL SELECT 'night, 22:00 to 03:59', count(*), sum(is_fraud), round(avg(is_fraud), 4) FROM tx WHERE trans_hour >= 22 OR trans_hour < 4
UNION ALL SELECT 'all other hours', count(*), sum(is_fraud), round(avg(is_fraud), 4) FROM tx WHERE trans_hour BETWEEN 4 AND 21
UNION ALL SELECT 'amount above 1400', count(*), sum(is_fraud), round(avg(is_fraud), 4) FROM tx WHERE amount > 1400
""")
display(spark.table("fraud_pipeline.ops.rule_sanity_checks"))

# COMMAND ----------

# Test period again, without the short-history cards that are 100% fraud.
# If the scores stay close, the rules do not depend on that odd pattern.
spark.sql("""
CREATE OR REPLACE TABLE fraud_pipeline.ops.rule_test_without_short_cards AS
WITH tx AS (
  SELECT f.trans_num, f.trans_ts, l.is_fraud, count(*) OVER (PARTITION BY f.card_id) AS card_total
  FROM fraud_pipeline.gold.transaction_features f JOIN fraud_pipeline.silver.fraud_labels l USING (trans_num)),
kept AS (SELECT * FROM tx WHERE trans_ts >= '2020-07-01' AND card_total >= 20),
flagged AS (SELECT DISTINCT trans_num, rule_version FROM fraud_pipeline.gold.fraud_alerts)
SELECT f.rule_version, count(*) AS flagged, sum(k.is_fraud) AS fraud_caught,
  (SELECT sum(is_fraud) FROM kept) AS total_fraud,
  round(sum(k.is_fraud) / count(*), 4) AS precision,
  round(sum(k.is_fraud) / (SELECT sum(is_fraud) FROM kept), 4) AS recall
FROM flagged f JOIN kept k USING (trans_num) GROUP BY f.rule_version""")
display(spark.table("fraud_pipeline.ops.rule_test_without_short_cards").orderBy("rule_version"))
