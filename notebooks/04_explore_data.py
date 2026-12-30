# Databricks notebook source
# Step 3: explore the original data (before any bad rows were added).
from pyspark.sql import functions as F

clean = "/Volumes/fraud_pipeline/landing/card_files/clean_batches"
raw = spark.read.option("header", True).csv(clean)

df = (
    raw.withColumn("ts", F.expr("try_to_timestamp(trans_date_trans_time, 'yyyy-MM-dd HH:mm:ss')"))
       .withColumn("amount", F.expr("try_cast(amt AS DECIMAL(12,2))"))
       .withColumn("fraud", F.expr("try_cast(is_fraud AS INT)"))
)

# COMMAND ----------

# 1. Sample rows
display(raw.limit(5))

# COMMAND ----------

# 2. For every column: missing values and number of different values
total = raw.count()
stats = raw.agg(
    *[F.count_if(F.col(c).isNull()).alias(f"{c}__missing") for c in raw.columns],
    *[F.approx_count_distinct(c).alias(f"{c}__distinct") for c in raw.columns],
).first()
display(spark.createDataFrame(
    [(c, stats[f"{c}__missing"], stats[f"{c}__distinct"]) for c in raw.columns],
    "column_name STRING, missing BIGINT, approx_distinct BIGINT",
))

# COMMAND ----------

# 3. Key facts: unique IDs, failed conversions, fraud, amounts
display(df.agg(
    F.count("*").alias("total_rows"),
    F.countDistinct("trans_num").alias("distinct_trans_num"),
    F.count_if(F.col("ts").isNull()).alias("bad_timestamps"),
    F.count_if(F.col("amount").isNull()).alias("bad_amounts"),
    F.sum("fraud").alias("fraud_rows"),
    F.round(F.avg("fraud") * 100, 3).alias("fraud_percent"),
    F.min("amount").alias("min_amount"),
    F.expr("percentile_approx(amount, 0.5)").alias("median_amount"),
    F.max("amount").alias("max_amount"),
))

# COMMAND ----------

# 4. How often do customers repeat? (one card number = one customer here)
per_card = df.groupBy("cc_num").agg(
    F.count("*").alias("transactions"),
    F.countDistinct(F.to_date("ts")).alias("active_days"),
)
display(per_card.agg(
    F.count("*").alias("cards"),
    F.min("transactions").alias("min_transactions"),
    F.expr("percentile_approx(transactions, 0.5)").alias("median_transactions"),
    F.max("transactions").alias("max_transactions"),
    F.expr("percentile_approx(active_days, 0.5)").alias("median_active_days"),
    F.count_if(F.col("transactions") < 20).alias("cards_under_20_transactions"),
))

# COMMAND ----------

# 5. Oddities: missing calendar days, merchant names, unix_time
days = df.select(F.to_date("ts").alias("d")).distinct()
calendar = spark.sql("SELECT explode(sequence(DATE'2019-01-01', DATE'2020-12-31')) AS d")
print("days with no transactions:", [str(r["d"]) for r in calendar.join(days, "d", "left_anti").orderBy("d").collect()])

m = df.agg(
    F.count_if(F.col("merchant").startswith("fraud_")).alias("with_prefix"),
    F.count_if(F.col("merchant").startswith("fraud_") & (F.col("fraud") == 0)).alias("with_prefix_not_fraud"),
).first()
print("merchant names starting with 'fraud_':", m["with_prefix"], "| of these NOT fraud:", m["with_prefix_not_fraud"])

display(df.select(
    "trans_date_trans_time",
    F.expr("timestamp_seconds(try_cast(unix_time AS BIGINT))").alias("time_from_unix_time"),
).limit(3))
