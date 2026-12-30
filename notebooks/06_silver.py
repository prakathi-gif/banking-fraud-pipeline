# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Step 5: Silver. Clean, validate and mask new Bronze rows.
# Good rows go to silver.transactions, bad rows go to silver.quarantine with a reason.
# The fraud answer (is_fraud) is kept in its own table, away from the fraud rules.
from pyspark.sql import functions as F, Window

# Normal runs use no prefix. The speed test in notebook 10 uses one.
dbutils.widgets.text("prefix", "")
prefix = dbutils.widgets.get("prefix")

bronze = f"fraud_pipeline.bronze.{prefix}transactions"
silver = f"fraud_pipeline.silver.{prefix}transactions"
labels = f"fraud_pipeline.silver.{prefix}fraud_labels"
quarantine = f"fraud_pipeline.silver.{prefix}quarantine"
run_log = f"fraud_pipeline.ops.{prefix}silver_run_log"
checkpoint = f"/Volumes/fraud_pipeline/ops/checkpoints/{prefix}silver_transactions"

spark.sql(f"""CREATE TABLE IF NOT EXISTS {silver} (
  trans_num STRING, trans_ts TIMESTAMP, card_id STRING, card_last4 STRING,
  merchant STRING, category STRING, amount DECIMAL(12,2), channel STRING,
  city STRING, state STRING, birth_year INT, distance_km DOUBLE,
  source_file STRING, file_arrived_at TIMESTAMP, silver_at TIMESTAMP
) COMMENT 'Clean card transactions. Card numbers are hashed; names, street and full birth date are removed.'""")

spark.sql(f"""CREATE TABLE IF NOT EXISTS {labels} (trans_num STRING, is_fraud INT)
COMMENT 'Correct answers. Only for testing the rules, never for building alerts.'""")

spark.sql(f"""CREATE TABLE IF NOT EXISTS {quarantine} (
  row_key STRING, trans_num STRING, reason STRING, trans_time_raw STRING, amount_raw STRING,
  source_file STRING, status STRING, quarantined_at TIMESTAMP
) COMMENT 'Rejected rows and why. The full original row stays in Bronze.'""")

spark.sql(f"""CREATE TABLE IF NOT EXISTS {run_log} (
  run_type STRING, batch_id BIGINT, rows_in BIGINT, rows_quarantined BIGINT,
  rows_inserted BIGINT, duplicates_skipped BIGINT, logged_at TIMESTAMP)""")

# COMMAND ----------

def blank(c):
    return F.col(c).isNull() | (F.trim(F.col(c)) == "")


def add_checks(df):
    """Convert types and list every reason a row is bad. No reason = good row."""
    return (
        df.withColumn("trans_ts", F.expr("try_to_timestamp(trans_date_trans_time, 'yyyy-MM-dd HH:mm:ss')"))
          .withColumn("amount", F.expr("try_cast(amt AS DECIMAL(12,2))"))
          .withColumn("reason", F.concat_ws(", ",
              F.when(blank("trans_num"), "missing_trans_num"),
              F.when(blank("cc_num"), "missing_card"),
              F.when(~blank("cc_num") & ~F.trim("cc_num").rlike("^[0-9]{11,19}$"), "invalid_card"),
              F.when(blank("amt"), "missing_amount"),
              F.when(~blank("amt") & F.col("amount").isNull(), "invalid_amount"),
              F.when(F.col("amount") < 0, "negative_amount"),
              F.when(F.col("amount") == 0, "zero_amount"),
              F.when(F.col("trans_ts").isNull(), "invalid_time"),
              F.when((F.col("trans_ts") > F.col("file_arrived_at")) | (F.col("trans_ts") < "2000-01-01"), "implausible_time"),
              F.when(blank("merchant") | blank("category"), "missing_merchant_or_category"),
          ))
    )


def clean_and_mask(df):
    """Keep only what later steps need, with personal data hashed or removed."""
    salt = F.expr("secret('fraud_pipeline', 'card_salt')")
    lat1, lon1, lat2, lon2 = [F.radians(F.expr(f"try_cast({c} AS DOUBLE)"))
                              for c in ["lat", "long", "merch_lat", "merch_long"]]
    h = (F.pow(F.sin((lat2 - lat1) / 2), 2)
         + F.cos(lat1) * F.cos(lat2) * F.pow(F.sin((lon2 - lon1) / 2), 2))
    channel = F.col("channel") if "channel" in df.columns else F.lit(None).cast("string")
    return df.select(
        "trans_num", "trans_ts",
        F.sha2(F.concat(salt, F.trim("cc_num")), 256).alias("card_id"),
        F.substring(F.trim("cc_num"), -4, 4).alias("card_last4"),
        F.regexp_replace("merchant", "^fraud_", "").alias("merchant"),
        "category", "amount", channel.alias("channel"), "city", "state",
        F.expr("try_cast(substring(dob, 1, 4) AS INT)").alias("birth_year"),
        F.round(2 * 6371 * F.asin(F.sqrt(h)), 2).alias("distance_km"),
        "source_file", "file_arrived_at", F.current_timestamp().alias("silver_at"),
        F.expr("try_cast(is_fraud AS INT)").alias("is_fraud"),
    )


def insert_new(session, df, table, keys):
    """MERGE that only adds rows whose key is not in the table yet. Returns rows added."""
    before = session.table(table).count()
    cols = session.table(table).columns
    df.select(*cols).createOrReplaceTempView("new_rows")
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    session.sql(f"""MERGE INTO {table} t USING new_rows s ON {on}
                    WHEN NOT MATCHED THEN INSERT ({', '.join(cols)})
                    VALUES ({', '.join('s.' + c for c in cols)})""").collect()
    return session.table(table).count() - before


def to_quarantine(df):
    """Keep what is needed to find and repair a bad row. The full row stays in Bronze."""
    raw_cols = ["trans_num", "trans_date_trans_time", "cc_num", "amt", "merchant", "category"]
    return (
        df.withColumn("row_key", F.sha2(F.concat(F.expr("secret('fraud_pipeline', 'card_salt')"),
                                               F.to_json(F.struct(*raw_cols))), 256))
        .select("row_key", "trans_num", "reason",
                F.col("trans_date_trans_time").alias("trans_time_raw"), F.col("amt").alias("amount_raw"),
                "source_file", F.lit("open").alias("status"), F.current_timestamp().alias("quarantined_at"))
        .dropDuplicates(["row_key", "source_file"])
    )


def find_conflicts(valid, silver_df):
    """Valid rows whose ID is already in Silver with a different amount, time or card."""
    stored = silver_df.select("trans_num", F.col("amount").alias("s_amount"),
                              F.col("trans_ts").alias("s_ts"), F.col("card_last4").alias("s_last4"))
    return (
        valid.join(stored, "trans_num")
        .filter((F.col("amount") != F.col("s_amount")) | (F.col("trans_ts") != F.col("s_ts"))
                | (F.substring(F.trim("cc_num"), -4, 4) != F.col("s_last4")))
        .drop("s_amount", "s_ts", "s_last4")
        .withColumn("reason", F.lit("conflicting_duplicate"))
    )


def process_batch(df, batch_id, run_type="new_files"):
    session = df.sparkSession
    checked = add_checks(df)

    bad = to_quarantine(checked.filter("reason <> ''"))
    n_bad = checked.filter("reason <> ''").count()
    insert_new(session, bad, quarantine, ["row_key", "source_file"])

    # MERGE fails or duplicates if one key appears twice in the new rows, so keep one copy first
    w = Window.partitionBy("trans_num").orderBy("loaded_at", "source_file")
    good = clean_and_mask(
        checked.filter("reason = ''").withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
    )
    rows_in = df.count()
    insert_new(session, good, labels, ["trans_num"])
    inserted = insert_new(session, good, silver, ["trans_num"])

    # An exact copy is skipped. A copy with different details needs a person to look at it.
    conflicts = to_quarantine(find_conflicts(checked.filter("reason = ''"), session.table(silver)))
    n_conflicts = conflicts.count()
    insert_new(session, conflicts, quarantine, ["row_key", "source_file"])
    n_bad += n_conflicts

    session.sql(f"""INSERT INTO {run_log} VALUES ('{run_type}', {batch_id}, {rows_in}, {n_bad},
                    {inserted}, {rows_in - n_bad - inserted}, current_timestamp())""").collect()


def load_silver():
    (
        spark.readStream.table(bronze)
        .writeStream.foreachBatch(process_batch)
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .start()
        .awaitTermination()
    )

# COMMAND ----------

load_silver()

# If a corrected version of a quarantined row has now reached Silver, mark it as fixed
spark.sql(f"""UPDATE {quarantine} SET status = 'fixed'
              WHERE status = 'open' AND reason <> 'conflicting_duplicate' AND trans_num IN (SELECT trans_num FROM {silver})""")

# COMMAND ----------

# Optional test: send ALL Bronze rows through again, as if the checkpoint had been lost.
# MERGE should add nothing.
dbutils.widgets.dropdown("replay_test", "no", ["no", "yes"])
if dbutils.widgets.get("replay_test") == "yes":
    process_batch(spark.table(bronze), -1, "replay_test")

display(spark.table(run_log).orderBy("logged_at"))
