# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Step 10: last task of the job. Fails the run if the tables do not add up,
# so a problem shows up as a red job instead of a wrong dashboard.
checks = spark.sql("""
WITH b AS (SELECT count(*) AS n, count(DISTINCT trans_num) AS ids FROM fraud_pipeline.bronze.transactions),
s AS (SELECT count(*) AS n, count(DISTINCT trans_num) AS ids,
             count_if(card_id IS NULL OR amount <= 0 OR trans_ts IS NULL) AS invalid
      FROM fraud_pipeline.silver.transactions),
q AS (SELECT count(DISTINCT trans_num) AS n FROM fraud_pipeline.silver.quarantine
      WHERE status = 'open' AND reason <> 'conflicting_duplicate'),
g AS (SELECT sum(transactions) AS n FROM fraud_pipeline.gold.customers),
a AS (SELECT count(*) AS n, count(DISTINCT trans_num, rule_id, rule_version) AS ids FROM fraud_pipeline.gold.fraud_alerts)
SELECT 'Every Bronze transaction is in Silver or open quarantine' AS check_name, b.ids - s.n - q.n AS problems FROM b, s, q
UNION ALL SELECT 'No repeated transactions in Silver', s.n - s.ids FROM s
UNION ALL SELECT 'No invalid rows in Silver', s.invalid FROM s
UNION ALL SELECT 'Gold customers add up to Silver', g.n - s.n FROM g, s
UNION ALL SELECT 'No repeated alerts', a.n - a.ids FROM a
""")
display(checks)

failed = [f"{r['check_name']}: {r['problems']}" for r in checks.collect() if r["problems"] != 0]
assert not failed, f"Quality checks failed: {failed}"
print("All quality checks passed")
