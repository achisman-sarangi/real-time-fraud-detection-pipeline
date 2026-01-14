from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json,
    col,
    window,
    count,
    sum as spark_sum,
    to_timestamp
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType
)

# --------------------------------------------------
# Spark Session
# --------------------------------------------------
spark = SparkSession.builder \
    .appName("RealTimeFraudDetection") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# --------------------------------------------------
# Kafka Source (Docker hostname)
# --------------------------------------------------
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "transactions") \
    .option("startingOffsets", "latest") \
    .load()

# --------------------------------------------------
# Schema
# --------------------------------------------------
schema = StructType([
    StructField("transaction_id", StringType()),
    StructField("user_id", StringType()),
    StructField("card_id", StringType()),
    StructField("merchant_id", StringType()),
    StructField("merchant_category", StringType()),
    StructField("amount", DoubleType()),
    StructField("currency", StringType()),
    StructField("payment_method", StringType()),
    StructField("device_id", StringType()),
    StructField("ip_address", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("event_time", StringType())
])

# --------------------------------------------------
# Parse JSON + Convert Event Time
# --------------------------------------------------
parsed_df = kafka_df.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select(
    col("data.*"),
    to_timestamp(col("data.event_time")).alias("event_time_ts")
)

# --------------------------------------------------
# Windowed Aggregations (Fraud Features)
# --------------------------------------------------
windowed_features = parsed_df \
    .withWatermark("event_time_ts", "1 minute") \
    .groupBy(
        window(col("event_time_ts"), "1 minute"),
        col("user_id")
    ) \
    .agg(
        count("*").alias("txn_count"),
        spark_sum("amount").alias("total_amount")
    )

# --------------------------------------------------
# Fraud Rules
# --------------------------------------------------
fraud_df = windowed_features.filter(
    (col("txn_count") >= 2) | (col("total_amount") >= 200)
)

# --------------------------------------------------
# Write Fraud Alerts to PostgreSQL
# --------------------------------------------------
def write_to_postgres(batch_df, batch_id):
    batch_df \
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("user_id"),
            col("txn_count"),
            col("total_amount")
        ) \
        .write \
        .mode("append") \
        .jdbc(
            url="jdbc:postgresql://postgres:5432/frauddb",
            table="fraud_alerts",
            properties={
                "user": "postgres",
                "password": "postgres",
                "driver": "org.postgresql.Driver"
            }
        )

query = fraud_df.writeStream \
    .foreachBatch(write_to_postgres) \
    .outputMode("update") \
    .start()

query.awaitTermination()


