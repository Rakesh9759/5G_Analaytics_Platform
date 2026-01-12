from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, date_format
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, BooleanType

TOPIC = "kpi.raw"
KAFKA_BOOTSTRAP = "kafka:9092"

MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "minio"
MINIO_SECRET_KEY = "minio123"

RAW_PATH = "s3a://raw/kafka_kpi_json"
BRONZE_PATH = "s3a://raw/kpi_parsed"          # keep in raw bucket for now; later you can add bronze bucket
CKPT_RAW = "s3a://checkpoints/kafka_kpi_json"
CKPT_BRONZE = "s3a://checkpoints/kpi_parsed"

schema = StructType([
    StructField("ts", StringType(), True),
    StructField("entity_id", StringType(), True),
    StructField("kpi_name", StringType(), True),
    StructField("value", DoubleType(), True),
    StructField("tags", StructType([
        StructField("region", StringType(), True),
        StructField("slice", StringType(), True),
    ]), True),
    StructField("fault_injected", BooleanType(), True),
    StructField("fault_type", StringType(), True),
])

spark = (
    SparkSession.builder
    .appName("kpi-kafka-to-minio")
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
    .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
    .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)

kafka_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "latest")
    .load()
)

# Keep a raw landing with Kafka metadata + raw JSON string
raw_df = kafka_df.select(
    col("timestamp").alias("kafka_ts"),
    col("topic"),
    col("partition"),
    col("offset"),
    col("value").cast("string").alias("json")
)

raw_query = (
    raw_df.writeStream
    .format("parquet")
    .option("path", RAW_PATH)
    .option("checkpointLocation", CKPT_RAW)
    .outputMode("append")
    .start()
)

# Parse into typed columns
parsed = raw_df.select(
    col("kafka_ts"),
    from_json(col("json"), schema).alias("e")
).select(
    col("kafka_ts"),
    col("e.ts").alias("event_ts_raw"),
    to_timestamp(col("e.ts")).alias("event_ts"),
    col("e.entity_id"),
    col("e.kpi_name"),
    col("e.value"),
    col("e.tags.region").alias("region"),
    col("e.tags.slice").alias("slice"),
    col("e.fault_injected"),
    col("e.fault_type"),
)

# Partitioning columns (date/hour) for efficient reads
parsed = parsed.withColumn("dt", date_format(col("event_ts"), "yyyy-MM-dd")) \
               .withColumn("hr", date_format(col("event_ts"), "HH"))

bronze_query = (
    parsed.writeStream
    .format("parquet")
    .option("path", BRONZE_PATH)
    .option("checkpointLocation", CKPT_BRONZE)
    .partitionBy("dt", "hr")
    .outputMode("append")
    .start()
)

spark.streams.awaitAnyTermination()
