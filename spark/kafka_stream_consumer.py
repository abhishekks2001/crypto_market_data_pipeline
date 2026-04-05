from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, current_timestamp
from pyspark.sql.types import StructType, StringType, DoubleType, IntegerType
import os
from dotenv import load_dotenv

load_dotenv()

os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["spark.hadoop.hadoop.native.lib"] = "false"


# Spark Session
# -------------------------------
spark = (
    SparkSession.builder
    .appName("KafkaCryptoStream")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.driver.host", "localhost")
    .config("spark.local.dir", "C:/spark-temp")

    # AWS configs
    .config("spark.hadoop.fs.s3a.access.key", os.getenv("AWS_ACCESS_KEY"))
    .config("spark.hadoop.fs.s3a.secret.key", os.getenv("AWS_SECRET_KEY"))
    .config("spark.hadoop.fs.s3a.endpoint", "s3.ap-south-1.amazonaws.com")

    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# Schema
# ------------------------------
schema = StructType() \
    .add("coin_id", StringType()) \
    .add("symbol", StringType()) \
    .add("name", StringType()) \
    .add("price", DoubleType()) \
    .add("market_cap", DoubleType()) \
    .add("volume", DoubleType()) \
    .add("rank", IntegerType()) \
    .add("timestamp", StringType())


# Kafka Read
# -------------------------------
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "crypto_market_updates") \
    .option("startingOffsets", "earliest") \
    .option("failOnDataLoss", "false") \
    .load()


# Parse JSON
# -------------------------------
parsed_df = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

bronze_df = parsed_df \
    .withColumn("timestamp", to_timestamp("timestamp")) \
    .withColumn("ingestion_time", current_timestamp()) \
    .dropna(subset=["coin_id", "price"])


# Batch Write Function
# -------------------------------
def write_to_sinks(batch_df, batch_id):
    try:
        print(f"Processing batch {batch_id}")

        # create date column
        batch_df = batch_df.withColumn(
            "date",
            col("timestamp").cast("date")
        )

        # DEBUG CHECK
        print("----- SCHEMA -----")
        batch_df.printSchema()

        print("----- COLUMNS -----")
        print(batch_df.columns)

        # write to s3
        batch_df.write \
            .mode("append") \
            .partitionBy("date") \
            .parquet("s3a://crypto-data-abhishek-2026/raw/crypto/")

        # postgres write
        postgres_url = (
            f"jdbc:postgresql://{os.getenv('POSTGRES_HOST')}:"
            f"{os.getenv('POSTGRES_PORT')}/"
            f"{os.getenv('POSTGRES_DB')}"
        )

        batch_df.drop("date").write \
            .format("jdbc") \
            .option("url", postgres_url) \
            .option("dbtable", "crypto_market_history") \
            .option("user", os.getenv("POSTGRES_USER")) \
            .option("password", os.getenv("POSTGRES_PASSWORD")) \
            .option("driver", "org.postgresql.Driver") \
            .mode("append") \
            .save()

        print(f"Batch {batch_id} completed")

    except Exception as e:
        print(f"Error in batch {batch_id}: {str(e)}")


# Stream Start
#--------------------------------
query = bronze_df.writeStream \
    .foreachBatch(write_to_sinks) \
    .outputMode("append") \
    .option("checkpointLocation", "C:/spark-temp/checkpoint") \
    .start()

query.awaitTermination()