from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, upper, round
from dotenv import load_dotenv
import os
import sys


# Load env variables
# -------------------------------
load_dotenv()

# Optional: pass date from Airflow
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


# Paths (dynamic) 
# -------------------------------
RAW_PATH = os.getenv("RAW_PATH", "s3a://crypto-data-abhishek-2026/raw/crypto/")
PROCESSED_PATH = os.getenv("PROCESSED_PATH", "s3a://crypto-data-abhishek-2026/processed/crypto/")


# READ (incremental) 
# -------------------------------
if process_date:
    print(f"Processing date: {process_date}")
    df = spark.read.parquet(f"{RAW_PATH}/date={process_date}")
else:
    print("No date provided, reading full dataset")
    df = spark.read.parquet(RAW_PATH)


# TRANSFORMATIONS 
# -------------------------------
processed_df = (
    df
    .dropDuplicates(["coin_id", "timestamp"])

    # Standardize text
    .withColumn("symbol", upper(col("symbol")))

    # Clean numeric columns
    .withColumn("price", round(col("price"), 2))
    .withColumn("market_cap", col("market_cap").cast("long"))
    .withColumn("volume", col("volume").cast("long"))

    # Business logic - price category
    .withColumn(
        "price_category",
        when(col("price") > 1000, "HIGH")
        .when(col("price") > 100, "MEDIUM")
        .otherwise("LOW")
    )

    # Business logic - volume category
    .withColumn(
        "volume_category",
        when(col("volume") > 1000000000, "VERY_HIGH")
        .when(col("volume") > 100000000, "HIGH")
        .when(col("volume") > 10000000, "MEDIUM")
        .otherwise("LOW")
    )

    # Data quality filters
    .filter(col("price").isNotNull())
    .filter(col("market_cap").isNotNull())
    .filter(col("rank").isNotNull())
)


# ADD PARTITION COLUMN
#--------------------------------
final_df = processed_df.withColumn("date", col("timestamp").cast("date"))


# WRITE (incremental safe)
# -------------------------------
final_df.write \
    .mode("append") \
    .partitionBy("date") \
    .parquet(PROCESSED_PATH)

print("Processed layer written successfully")