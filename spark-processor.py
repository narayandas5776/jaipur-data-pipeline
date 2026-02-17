import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, avg
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

os.environ['PYSPARK_SUBMIT_ARGS'] = '--driver-java-options "-Duser.timezone=UTC" --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.6.0 pyspark-shell'

spark = SparkSession.builder \
    .appName("JaipurTrafficProject") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("location", StringType(), True),
    StructField("vehicle_count", IntegerType(), True),
    StructField("avg_speed", IntegerType(), True),
    StructField("timestamp", StringType(), True)
])

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "jaipur-traffic-data") \
    .load()

json_df = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

def sink_data(batch_df, batch_id):
    if batch_df.count() > 0:
        analytics = batch_df.groupBy("location").agg(
            avg("avg_speed").alias("current_avg_speed")
        )
        analytics.show()
        batch_df.write.mode("append").parquet("C:/Narayan/jaipur-data-pipeline/data_lake/traffic")
        try:
            analytics.write \
                .format("jdbc") \
                .option("url", "jdbc:postgresql://localhost:5432/jaipur_traffic?options=-c%20timezone=UTC") \
                .option("dbtable", "live_traffic") \
                .option("user", "narayan") \
                .option("password", "password123") \
                .option("driver", "org.postgresql.Driver") \
                .mode("append") \
                .save()
            print("Successfully Synced to PostgreSQL!")
        except Exception as e:
            print(f"DB Sync Error: {e}")
query = json_df.writeStream.foreachBatch(sink_data).start()
print("🧠 Spark Processing Active... Watching Jaipur Traffic...")
query.awaitTermination()