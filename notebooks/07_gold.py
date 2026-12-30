# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Step 6: Gold. Customer and merchant tables, fraud alerts and a daily summary.
# This notebook never reads silver.fraud_labels, so is_fraud cannot reach the rules.

silver = "fraud_pipeline.silver.transactions"
features = "fraud_pipeline.gold.transaction_features"
rules = "fraud_pipeline.gold.fraud_rules"
alerts = "fraud_pipeline.gold.fraud_alerts"

# COMMAND ----------

# Rules live in a table, not in the code. To change a rule, add a new version and
# switch the old one off, so every old alert can still be explained.
spark.sql(f"""CREATE TABLE IF NOT EXISTS {rules} (
  rule_id STRING, rule_version INT, rule_name STRING,
  threshold DOUBLE, min_amount DOUBLE, description STRING,
  is_active BOOLEAN, created_at TIMESTAMP)""")

# Version 1 uses simple starting guesses. Step 7 sets better values on earlier data only.
spark.sql(f"""
MERGE INTO {rules} t
USING (SELECT * FROM VALUES
  ('R1', 1, 'high_amount',      1000D, 0D,   'Amount is at least the threshold'),
  ('R2', 1, 'unusual_for_card', 5D,    100D, 'Amount is at least threshold x the card average of the last 30 days'),
  ('R3', 1, 'many_in_one_hour', 4D,    0D,   'At least threshold transactions on the card within one hour'),
  ('R4', 1, 'large_at_night',   500D,  0D,   'Amount is at least the threshold between 22:00 and 03:59')
  AS v(rule_id, rule_version, rule_name, threshold, min_amount, description)) s
ON t.rule_id = s.rule_id AND t.rule_version = s.rule_version
WHEN NOT MATCHED THEN INSERT
  (rule_id, rule_version, rule_name, threshold, min_amount, description, is_active, created_at)
  VALUES
  (s.rule_id, s.rule_version, s.rule_name, s.threshold, s.min_amount, s.description, true, current_timestamp())
""")

# COMMAND ----------

# The amount that 95% of transactions stay under, per category and month.
# Rule R5 uses the month before the transaction, so it never looks ahead.
spark.sql(f"""
CREATE OR REPLACE TABLE fraud_pipeline.gold.category_monthly AS
SELECT category, date_trunc('MONTH', trans_ts) AS month,
  percentile_approx(amount, 0.95) AS p95_amount
FROM {silver} GROUP BY ALL
""")

# COMMAND ----------

# Facts about each transaction, using only what was known at that moment.
# The windows look backwards only, so no future data leaks into a rule.
spark.sql(f"""
CREATE OR REPLACE TABLE {features} AS
SELECT
  t.trans_num, t.trans_ts, t.card_id, t.merchant, t.category, t.amount, t.file_arrived_at,
  c.p95_amount AS category_p95_last_month,
  hour(trans_ts) AS trans_hour,
  avg(amount) OVER last_30_days AS avg_amount_30d,
  count(*)    OVER last_30_days AS trans_count_30d,
  count(*)    OVER last_hour    AS trans_count_1h
FROM {silver} t
LEFT JOIN fraud_pipeline.gold.category_monthly c
  ON c.category = t.category AND c.month = add_months(date_trunc('MONTH', t.trans_ts), -1)
WINDOW
  last_30_days AS (PARTITION BY card_id ORDER BY unix_timestamp(trans_ts)
                   RANGE BETWEEN 2592000 PRECEDING AND 1 PRECEDING),
  last_hour    AS (PARTITION BY card_id ORDER BY unix_timestamp(trans_ts)
                   RANGE BETWEEN 3600 PRECEDING AND CURRENT ROW)
""")

# COMMAND ----------

# One alert per transaction, rule and rule version. Rerunning adds nothing twice.
spark.sql(f"""CREATE TABLE IF NOT EXISTS {alerts} (
  trans_num STRING, rule_id STRING, rule_version INT, rule_name STRING,
  card_id STRING, merchant STRING, amount DECIMAL(12,2), trans_ts TIMESTAMP,
  file_arrived_at TIMESTAMP, alerted_at TIMESTAMP)""")

spark.sql(f"""
MERGE INTO {alerts} t
USING (
  SELECT f.*, r.rule_id, r.rule_version, r.rule_name
  FROM {features} f CROSS JOIN {rules} r
  WHERE r.is_active AND CASE r.rule_id
    WHEN 'R1' THEN f.amount >= r.threshold
    WHEN 'R2' THEN f.trans_count_30d >= 5 AND f.amount >= r.min_amount
                   AND f.amount >= r.threshold * f.avg_amount_30d
    WHEN 'R3' THEN f.trans_count_1h >= r.threshold
    WHEN 'R4' THEN (f.trans_hour >= 22 OR f.trans_hour < 4) AND f.amount >= r.threshold
    WHEN 'R5' THEN (f.trans_hour >= 22 OR f.trans_hour < 4) AND f.amount >= r.min_amount
                   AND f.amount >= r.threshold * f.category_p95_last_month
    ELSE false END
) s
ON t.trans_num = s.trans_num AND t.rule_id = s.rule_id AND t.rule_version = s.rule_version
WHEN NOT MATCHED THEN INSERT
  (trans_num, rule_id, rule_version, rule_name, card_id, merchant, amount, trans_ts, file_arrived_at, alerted_at)
  VALUES (s.trans_num, s.rule_id, s.rule_version, s.rule_name, s.card_id, s.merchant, s.amount,
          s.trans_ts, s.file_arrived_at, current_timestamp())
""")

# COMMAND ----------

# Business tables. These are rebuilt each run, which also picks up late rows correctly.
spark.sql(f"""
CREATE OR REPLACE TABLE fraud_pipeline.gold.customers AS
SELECT card_id,
  max_by(card_last4, trans_ts) AS card_last4, max_by(city, trans_ts) AS city,
  max_by(state, trans_ts) AS state, max_by(birth_year, trans_ts) AS birth_year,
  min(trans_ts) AS first_transaction, max(trans_ts) AS last_transaction,
  count(*) AS transactions, sum(amount) AS total_amount, round(avg(amount), 2) AS avg_amount
FROM {silver} GROUP BY card_id
""")

spark.sql(f"""
CREATE OR REPLACE TABLE fraud_pipeline.gold.merchants AS
SELECT merchant, category, count(*) AS transactions, count(DISTINCT card_id) AS customers,
  sum(amount) AS total_amount, round(avg(amount), 2) AS avg_amount
FROM {silver} GROUP BY merchant, category
""")

spark.sql(f"""
CREATE OR REPLACE TABLE fraud_pipeline.gold.daily_summary AS
WITH flagged AS (
  SELECT DISTINCT a.trans_num FROM {alerts} a
  JOIN {rules} r ON a.rule_id = r.rule_id AND a.rule_version = r.rule_version AND r.is_active)
SELECT to_date(s.trans_ts) AS trans_date, s.category, count(*) AS transactions,
  sum(s.amount) AS total_amount, count(DISTINCT s.card_id) AS active_cards,
  count(f.trans_num) AS flagged_transactions
FROM {silver} s LEFT JOIN flagged f ON s.trans_num = f.trans_num
GROUP BY to_date(s.trans_ts), s.category
""")

# COMMAND ----------

display(spark.sql(f"""
SELECT rule_id, rule_version, rule_name, count(*) AS alerts
FROM {alerts} GROUP BY ALL ORDER BY rule_id, rule_version"""))
