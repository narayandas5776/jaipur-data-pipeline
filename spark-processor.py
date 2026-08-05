import os
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, avg, current_timestamp, count
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# ============================================
# CONFIGURATION (from environment variables)
# ============================================
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "jaipur-traffic-data")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "jaipur_traffic")
POSTGRES_USER = os.getenv("POSTGRES_USER", "narayan")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "password123")
DATA_LAKE_PATH = os.getenv("DATA_LAKE_PATH", "/data_lake/traffic")

JDBC_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}?options=-c%20timezone=UTC"

# ============================================
# SPARK SESSION
# ============================================
spark = SparkSession.builder \
    .appName("JaipurTraffic_Research_Pipeline") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# ============================================
# SCHEMA
# ============================================
schema = StructType([
    StructField("location", StringType(), True),
    StructField("vehicle_count", IntegerType(), True),
    StructField("avg_speed", IntegerType(), True),
    StructField("timestamp", StringType(), True)
])

# ============================================
# READ STREAM FROM KAFKA
# ============================================
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("subscribe", KAFKA_TOPIC) \
    .option("startingOffsets", "latest") \
    .load()

# Parse JSON + keep the Kafka partition column for partition-level metrics
json_df = df.selectExpr("CAST(value AS STRING) AS value", "partition") \
    .select(
        from_json(col("value"), schema).alias("data"),
        col("partition")
    ) \
    .select("data.*", "partition") \
    .withColumn("ingestion_time", current_timestamp())

# ============================================
# SINK FUNCTION
# ============================================
def sink_data(batch_df, batch_id):
    if batch_df.count() > 0:
        start_time = time.time()

        # ---- 1. Location-level analytics (for main dashboard) ----
        analytics = batch_df.groupBy("location").agg(
            avg("avg_speed").alias("current_avg_speed"),
            avg("vehicle_count").alias("avg_vehicle_count")
        ).withColumn("processed_at", current_timestamp())

        # ---- 2. Partition-level metrics (for partition distribution) ----
        partition_metrics = batch_df.groupBy("partition", "location").agg(
            count("*").alias("message_count"),
            avg("avg_speed").alias("avg_speed"),
            avg("vehicle_count").alias("avg_vehicle_count")
        ).withColumn("processed_at", current_timestamp())

        end_time = time.time()
        batch_latency_ms = (end_time - start_time) * 1000

        print(f"\n--- Batch ID: {batch_id} | Latency: {batch_latency_ms:.2f}ms ---")
        print("Location Analytics:")
        analytics.show(truncate=False)
        print("Partition Metrics:")
        partition_metrics.show(truncate=False)

        # ---- 3. Write raw data to data lake (parquet) ----
        batch_df.write.mode("append").parquet(DATA_LAKE_PATH)

        # ---- 4. Write to PostgreSQL ----
        try:
            analytics.write \
                .format("jdbc") \
                .option("url", JDBC_URL) \
                .option("dbtable", "live_traffic") \
                .option("user", POSTGRES_USER) \
                .option("password", POSTGRES_PASSWORD) \
                .option("driver", "org.postgresql.Driver") \
                .mode("append") \
                .save()
            print("Synced location analytics to PostgreSQL (live_traffic)")
        except Exception as e:
            print(f"DB Sync Error (live_traffic): {e}")

        try:
            partition_metrics.write \
                .format("jdbc") \
                .option("url", JDBC_URL) \
                .option("dbtable", "partition_metrics") \
                .option("user", POSTGRES_USER) \
                .option("password", POSTGRES_PASSWORD) \
                .option("driver", "org.postgresql.Driver") \
                .mode("append") \
                .save()
            print("Synced partition metrics to PostgreSQL (partition_metrics)")
        except Exception as e:
            print(f"DB Sync Error (partition_metrics): {e}")
    else:
        print("Waiting for new traffic data from Jaipur sensors...")

# ============================================
# START STREAMING
# ============================================
query = json_df.writeStream \
    .foreachBatch(sink_data) \
    .trigger(processingTime='5 seconds') \
    .start()

print(f"Spark Processor started. Listening on topic '{KAFKA_TOPIC}' at {KAFKA_BOOTSTRAP_SERVERS}")

try:
    query.awaitTermination()
except KeyboardInterrupt:
    query.stop()