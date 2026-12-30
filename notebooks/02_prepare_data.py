# Databricks notebook source
# Step 2: prepare the data.
# Part A: check the two original Kaggle files.
dbutils.fs.mkdirs("/Volumes/fraud_pipeline/landing/card_files/source")

# COMMAND ----------

src = "/Volumes/fraud_pipeline/landing/card_files/source"
for f in dbutils.fs.ls(src):
    print(f.name, round(f.size / 1024 / 1024, 1), "MB")

for name in ["fraudTrain.csv", "fraudTest.csv"]:
    df = spark.read.option("header", True).csv(f"{src}/{name}")
    print(name, "rows:", df.count(), "columns:", len(df.columns))

df.printSchema()

# COMMAND ----------

# Part B: split the data into one clean batch per month.
from pyspark.sql import functions as F

src = "/Volumes/fraud_pipeline/landing/card_files/source"
clean = "/Volumes/fraud_pipeline/landing/card_files/clean_batches"

all_rows = (
    spark.read.option("header", True)
    .csv([f"{src}/fraudTrain.csv", f"{src}/fraudTest.csv"])
    .drop("_c0")
    # "2019-01-01 00:00:18" -> "2019_01"
    .withColumn("batch_month", F.translate(F.substring("trans_date_trans_time", 1, 7), "-", "_"))
)

(
    all_rows.coalesce(1)
    .write.mode("overwrite")
    .option("header", True)
    .partitionBy("batch_month")
    .csv(clean)
)

# COMMAND ----------

# Check: no rows lost or added by the split
batches = spark.read.option("header", True).csv(clean)

summary = (
    batches.groupBy("batch_month")
    .agg(
        F.count("*").alias("rows"),
        F.min("trans_date_trans_time").alias("first_transaction"),
        F.max("trans_date_trans_time").alias("last_transaction"),
    )
    .orderBy("batch_month")
)
display(summary)

before, after = all_rows.count(), batches.count()
print("rows before:", before, "| rows after:", after, "| match:", before == after)
