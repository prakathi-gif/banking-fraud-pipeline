-- Queries behind the Streamlit app, copied from dashboard/fraud_pipeline.lvdash.json.
-- In Databricks, run ONE query at a time, download the result as CSV,
-- and save it in streamlit_app/data/ with the file name shown above the query.

-- ============================================================
-- 1. Save as: headline.csv
-- One row with the six headline numbers.
-- ============================================================
SELECT
  (SELECT count(*) FROM fraud_pipeline.silver.transactions) AS clean_transactions,
  (SELECT count(*) FROM fraud_pipeline.gold.fraud_alerts a
     JOIN fraud_pipeline.gold.fraud_rules r USING (rule_id, rule_version) WHERE r.is_active) AS active_alerts,
  (SELECT count(*) FROM fraud_pipeline.silver.quarantine WHERE status = 'open') AS open_quarantine,
  (SELECT precision FROM fraud_pipeline.ops.rule_test_results
     WHERE period = 'test' AND rule_version = 3 AND rule_id = 'ALL RULES') AS test_precision,
  (SELECT recall FROM fraud_pipeline.ops.rule_test_results
     WHERE period = 'test' AND rule_version = 3 AND rule_id = 'ALL RULES') AS test_recall,
  (SELECT count_if(passed) / count(passed) FROM fraud_pipeline.ops.reliability_results) AS tests_passed;

-- ============================================================
-- 2. Save as: monthly.csv
-- Transactions and flagged transactions per month.
-- ============================================================
SELECT date_format(trans_date, 'yyyy-MM') AS month, sum(transactions) AS transactions,
  sum(flagged_transactions) AS flagged
FROM fraud_pipeline.gold.daily_summary GROUP BY 1 ORDER BY 1;

-- ============================================================
-- 3. Save as: bad_rows.csv
-- Bad rows added on purpose, and how many the pipeline handled.
-- ============================================================
SELECT replace(issue, '_', ' ') AS issue, 'Added' AS stage, sum(added) AS row_count
FROM fraud_pipeline.ops.added_vs_caught GROUP BY ALL
UNION ALL
SELECT replace(issue, '_', ' '), 'Handled', sum(caught)
FROM fraud_pipeline.ops.added_vs_caught GROUP BY ALL;

-- ============================================================
-- 4. Save as: rule_quality.csv
-- Precision and recall of each rule version, July to December 2020.
-- ============================================================
SELECT concat('Version ', rule_version) AS version, 'Precision' AS measure, precision AS score
FROM fraud_pipeline.ops.rule_test_results WHERE period = 'test' AND rule_id = 'ALL RULES'
UNION ALL
SELECT concat('Version ', rule_version), 'Recall', recall
FROM fraud_pipeline.ops.rule_test_results WHERE period = 'test' AND rule_id = 'ALL RULES';

-- ============================================================
-- 5. Save as: latest_alerts.csv
-- The latest 100 alerts. Cards show only the last 4 digits.
-- ============================================================
SELECT a.trans_ts, concat('****', c.card_last4) AS card, a.merchant, a.amount,
  concat(a.rule_id, ' v', a.rule_version) AS rule
FROM fraud_pipeline.gold.fraud_alerts a
JOIN fraud_pipeline.gold.fraud_rules r USING (rule_id, rule_version)
JOIN fraud_pipeline.gold.customers c ON a.card_id = c.card_id
WHERE r.is_active ORDER BY a.trans_ts DESC LIMIT 100;
