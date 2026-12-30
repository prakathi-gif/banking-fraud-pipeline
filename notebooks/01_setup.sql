-- Databricks notebook source
-- Step 1: create the catalog, schemas and volumes.
-- Safe to rerun: every statement uses IF NOT EXISTS.

CREATE CATALOG IF NOT EXISTS fraud_pipeline
COMMENT 'Banking fraud detection pipeline. Synthetic data (Sparkov) with bad rows added on purpose.';

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS fraud_pipeline.landing COMMENT 'Raw files as they arrive';
CREATE SCHEMA IF NOT EXISTS fraud_pipeline.bronze  COMMENT 'Raw rows loaded into Delta, with file name and load time';
CREATE SCHEMA IF NOT EXISTS fraud_pipeline.silver  COMMENT 'Clean, validated, masked rows, plus quarantine';
CREATE SCHEMA IF NOT EXISTS fraud_pipeline.gold    COMMENT 'Customer and merchant tables, summaries, fraud alerts';
CREATE SCHEMA IF NOT EXISTS fraud_pipeline.ops     COMMENT 'Pipeline bookkeeping: checkpoints, logs, test results';

-- COMMAND ----------

CREATE VOLUME IF NOT EXISTS fraud_pipeline.landing.card_files COMMENT 'Card transaction CSV batches';
CREATE VOLUME IF NOT EXISTS fraud_pipeline.ops.checkpoints    COMMENT 'Auto Loader and streaming progress';

-- COMMAND ----------

-- Check 1: expect landing, bronze, silver, gold, ops (plus default and information_schema)
SHOW SCHEMAS IN fraud_pipeline;

-- COMMAND ----------

-- Check 2: expect exactly 2 rows, both MANAGED
SELECT volume_schema, volume_name, volume_type
FROM fraud_pipeline.information_schema.volumes
ORDER BY volume_schema;

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Check 3: write, read and delete a small test file in each volume
-- MAGIC for path in ["/Volumes/fraud_pipeline/landing/card_files",
-- MAGIC              "/Volumes/fraud_pipeline/ops/checkpoints"]:
-- MAGIC     test_file = f"{path}/_setup_test.txt"
-- MAGIC     dbutils.fs.put(test_file, "ok", overwrite=True)
-- MAGIC     content = dbutils.fs.head(test_file)
-- MAGIC     dbutils.fs.rm(test_file)
-- MAGIC     print(path, "->", content)
