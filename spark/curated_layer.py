from pyspark.sql import SparkSession
from pyspark.sql.functions import (col, avg, max, to_date, lag, rank, current_timestamp)
from pyspark.sql.window import Window
from dotenv import load_dotenv
import os
import sys


# Load env variables
load_dotenv()

process_date = sys.argv[1] if len(sys.argv) > 1 else None


# Spark session configuration
# -------------------------------
spark = (
    SparkSession.builder
    .appName("ProcessedLayer")
    .master("local[*]")
    .config("spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.access.key", os.getenv("AWS_ACCESS_KEY"))
    .config("spark.hadoop.fs.s3a.secret.key", os.getenv("AWS_SECRET_KEY"))
    .config("spark.hadoop.fs.s3a.endpoint", "s3.ap-south-1.amazonaws.com")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# Paths
# -------------------------------
PROCESSED_PATH = os.getenv("PROCESSED_PATH", "s3a://crypto-data-abhishek-2026/processed/crypto/")
CURATED_PATH = os.getenv("CURATED_PATH", "s3a://crypto-data-abhishek-2026/curated/")


# READ (incremental)
# -------------------------------
if process_date:
    print(f"Processing date: {process_date}")
    df = spark.read.parquet(f"{PROCESSED_PATH}/date={process_date}")
else:
    df = spark.read.parquet(PROCESSED_PATH)

df = df.filter(col("timestamp").isNotNull())


# AUDIT COLUMN
df = df.withColumn("processed_time", current_timestamp())

# 1. DAILY PRICE TREND
#-------------------------
daily_trend_df = df \
    .withColumn("date", to_date("timestamp")) \
    .groupBy("date") \
    .agg(avg("price").alias("avg_price")) \
    .withColumn("processed_time", current_timestamp())


# 2. LATEST SNAPSHOT + TOP COINS
#---------------------------------
window_latest = Window.partitionBy("coin_id").orderBy(col("timestamp").desc())

latest_df = df \
    .withColumn("rn", rank().over(window_latest)) \
    .filter(col("rn") == 1) \
    .drop("rn")

top_coins_df = latest_df \
    .orderBy(col("market_cap").desc()) \
    .limit(10) \
    .withColumn("processed_time", current_timestamp())


# 3. MAX VOLUME PER COIN
#------------------------------------
volume_df = df.groupBy("coin_id") \
    .agg(max("volume").alias("max_volume")) \
    .withColumn("processed_time", current_timestamp())


# 4. PRICE CHANGE
#------------------------------------
window_price = Window.partitionBy("coin_id").orderBy("timestamp")

price_change_df = df \
    .withColumn("prev_price", lag("price").over(window_price)) \
    .withColumn("price_change", col("price") - col("prev_price")) \
    .withColumn("processed_time", current_timestamp())


# WRITE (APPEND MODE)
#--------------------------------

daily_trend_df.write \
    .mode("append") \
    .partitionBy("date") \
    .parquet(f"{CURATED_PATH}/daily_trend/")

top_coins_df.write \
    .mode("overwrite") \
    .parquet(f"{CURATED_PATH}/top_coins/")   # snapshot → overwrite OK

volume_df.write \
    .mode("append") \
    .parquet(f"{CURATED_PATH}/volume_metrics/")

price_change_df.write \
    .mode("append") \
    .partitionBy("coin_id") \
    .parquet(f"{CURATED_PATH}/price_change/")

print("Curated layer created successfully")