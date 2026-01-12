# from pyspark.sql import SparkSession
# from pyspark.sql.functions import col, from_json, to_timestamp, date_format
# from pyspark.sql.types import StructType, StructField, StringType, DoubleType, BooleanType

# TOPIC = "kpi.raw"
# KAFKA_BOOTSTRAP = "kafka:9092"

# MINIO_ENDPOINT = "http://minio:9000"
# MINIO_ACCESS_KEY = "minio"
# MINIO_SECRET_KEY = "minio123"

# RAW_PATH = "s3a://raw/kafka_kpi_json"
# BRONZE_PATH = "s3a://raw/kpi_parsed"
# CKPT_RAW = "s3a://checkpoints/kafka_kpi_json"
# CKPT_BRONZE = "s3a://checkpoints/kpi_parsed"

# schema = StructType([
#     StructField("ts", StringType(), True),
#     StructField("entity_id", StringType(), True),
#     StructField("kpi_name", StringType(), True),
#     StructField("value", DoubleType(), True),
#     StructField("tags", StructType([
#         StructField("region", StringType(), True),
#         StructField("slice", StringType(), True),
#     ]), True),
#     StructField("fault_injected", BooleanType(), True),
#     StructField("fault_type", StringType(), True),
# ])

# spark = (
#     SparkSession.builder
#     .appName("kpi-kafka-to-minio")
#     .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
#     .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
#     .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
#     .config("spark.hadoop.fs.s3a.path.style.access", "true")
#     .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
#     .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
#     .getOrCreate()
# )

# kafka_df = (
#     spark.readStream.format("kafka")
#     .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
#     .option("subscribe", TOPIC)
#     .option("startingOffsets", "latest")
#     .load()
# )

# raw_df = kafka_df.select(
#     col("timestamp").alias("kafka_ts"),
#     col("topic"),
#     col("partition"),
#     col("offset"),
#     col("value").cast("string").alias("json")
# )

# raw_query = (
#     raw_df.writeStream
#     .format("parquet")
#     .option("path", RAW_PATH)
#     .option("checkpointLocation", CKPT_RAW)
#     .outputMode("append")
#     .start()
# )

# parsed = raw_df.select(
#     col("kafka_ts"),
#     from_json(col("json"), schema).alias("e")
# ).select(
#     col("kafka_ts"),
#     col("e.ts").alias("event_ts_raw"),
#     to_timestamp(col("e.ts")).alias("event_ts"),
#     col("e.entity_id"),
#     col("e.kpi_name"),
#     col("e.value"),
#     col("e.tags.region").alias("region"),
#     col("e.tags.slice").alias("slice"),
#     col("e.fault_injected"),
#     col("e.fault_type"),
# )

# parsed = parsed.withColumn("dt", date_format(col("event_ts"), "yyyy-MM-dd")) \
#                .withColumn("hr", date_format(col("event_ts"), "HH"))

# bronze_query = (
#     parsed.writeStream
#     .format("parquet")
#     .option("path", BRONZE_PATH)
#     .option("checkpointLocation", CKPT_BRONZE)
#     .partitionBy("dt", "hr")
#     .outputMode("append")
#     .start()
# )

# spark.streams.awaitAnyTermination()

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, date_format, window, avg, stddev, min, max, count, expr
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, BooleanType

TOPIC = "kpi.raw"
KAFKA_BOOTSTRAP = "kafka:9092"

MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "minio"
MINIO_SECRET_KEY = "minio123"

# Existing outputs (unchanged)
RAW_PATH = "s3a://raw/kafka_kpi_json"
BRONZE_PATH = "s3a://raw/kpi_parsed"
CKPT_RAW = "s3a://checkpoints/kafka_kpi_json"
CKPT_BRONZE = "s3a://checkpoints/kpi_parsed"

# New outputs (Milestone 2)
FEATURES_PATH = "s3a://raw/features_windowed"
CKPT_FEATURES = "s3a://checkpoints/features_windowed"

DQ_BAD_JSON_PATH = "s3a://raw/dq_bad_json"
CKPT_DQ_BAD_JSON = "s3a://checkpoints/dq_bad_json"

DQ_MISSING_PATH = "s3a://raw/dq_missingness"
CKPT_DQ_MISSING = "s3a://checkpoints/dq_missingness"

# Updated schema (backward-compatible): adds event_id + fault_id
schema = StructType([
    StructField("event_id", StringType(), True),       # NEW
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
    StructField("fault_id", StringType(), True),       # NEW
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

spark.sparkContext.setLogLevel("WARN")

kafka_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "latest")
    .load()
)

raw_df = kafka_df.select(
    col("timestamp").alias("kafka_ts"),
    col("topic"),
    col("partition"),
    col("offset"),
    col("value").cast("string").alias("json")
)

# 1) RAW sink (unchanged)
raw_query = (
    raw_df.writeStream
    .format("parquet")
    .option("path", RAW_PATH)
    .option("checkpointLocation", CKPT_RAW)
    .outputMode("append")
    .start()
)

# Parse JSON once (we will reuse)
parsed_with_e = raw_df.select(
    col("kafka_ts"),
    col("json"),
    from_json(col("json"), schema).alias("e")
)

# 2) DQ: bad JSON records (schema parse failures)
bad_json = parsed_with_e.filter(col("e").isNull()).select("kafka_ts", "json")

bad_json_query = (
    bad_json.writeStream
    .format("json")
    .option("path", DQ_BAD_JSON_PATH)
    .option("checkpointLocation", CKPT_DQ_BAD_JSON)
    .outputMode("append")
    .start()
)

# Main parsed stream (drop null parse results for downstream tables)
parsed = (
    parsed_with_e
    .filter(col("e").isNotNull())
    .select(
        col("kafka_ts"),
        col("e.event_id").alias("event_id"),
        col("e.ts").alias("event_ts_raw"),
        to_timestamp(col("e.ts")).alias("event_ts"),
        col("e.entity_id"),
        col("e.kpi_name"),
        col("e.value"),
        col("e.tags.region").alias("region"),
        col("e.tags.slice").alias("slice"),
        col("e.fault_injected"),
        col("e.fault_type"),
        col("e.fault_id").alias("fault_id"),
    )
)

# Partition columns for bronze/features/dq
parsed = (
    parsed
    .withColumn("dt", date_format(col("event_ts"), "yyyy-MM-dd"))
    .withColumn("hr", date_format(col("event_ts"), "HH"))
)

# 3) BRONZE sink (unchanged paths/checkpoints; now includes event_id/fault_id)
bronze_query = (
    parsed.writeStream
    .format("parquet")
    .option("path", BRONZE_PATH)
    .option("checkpointLocation", CKPT_BRONZE)
    .partitionBy("dt", "hr")
    .outputMode("append")
    .start()
)

# 4) DQ: missingness summary per minute
# Note: only evaluates within successfully parsed records
dq_missing = (
    parsed.select(
        col("event_ts"),
        expr("CASE WHEN event_ts IS NULL THEN 1 ELSE 0 END").alias("missing_event_ts"),
        expr("CASE WHEN entity_id IS NULL THEN 1 ELSE 0 END").alias("missing_entity_id"),
        expr("CASE WHEN kpi_name IS NULL THEN 1 ELSE 0 END").alias("missing_kpi_name"),
        expr("CASE WHEN value IS NULL THEN 1 ELSE 0 END").alias("missing_value"),
    )
    .withWatermark("event_ts", "2 minutes")
    .groupBy(window(col("event_ts"), "1 minute").alias("w"))
    .agg(
        count("*").alias("total_cnt"),
        expr("sum(missing_event_ts)").alias("missing_event_ts_cnt"),
        expr("sum(missing_entity_id)").alias("missing_entity_id_cnt"),
        expr("sum(missing_kpi_name)").alias("missing_kpi_name_cnt"),
        expr("sum(missing_value)").alias("missing_value_cnt"),
    )
    .select(
        col("w.start").alias("window_start"),
        col("w.end").alias("window_end"),
        "total_cnt",
        "missing_event_ts_cnt",
        "missing_entity_id_cnt",
        "missing_kpi_name_cnt",
        "missing_value_cnt",
    )
    .withColumn("dt", date_format(col("window_start"), "yyyy-MM-dd"))
    .withColumn("hr", date_format(col("window_start"), "HH"))
)

dq_missing_query = (
    dq_missing.writeStream
    .format("parquet")
    .option("path", DQ_MISSING_PATH)
    .option("checkpointLocation", CKPT_DQ_MISSING)
    .partitionBy("dt", "hr")
    .outputMode("append")
    .start()
)

# 5) FEATURES: windowed aggregation (1-minute windows)
# Clean rows for features computation
parsed_clean = parsed.filter(
    col("event_ts").isNotNull() &
    col("entity_id").isNotNull() &
    col("kpi_name").isNotNull() &
    col("value").isNotNull()
)

features = (
    parsed_clean
    .withWatermark("event_ts", "2 minutes")
    .groupBy(
        window(col("event_ts"), "1 minute").alias("w"),
        col("entity_id"),
        col("kpi_name"),
        col("region"),
        col("slice"),
    )
    .agg(
        count("*").alias("n"),
        avg("value").alias("mean"),
        stddev("value").alias("stddev"),
        min("value").alias("min"),
        max("value").alias("max"),
        expr("percentile_approx(value, 0.5)").alias("p50"),
        expr("percentile_approx(value, 0.95)").alias("p95"),
        expr("max(CASE WHEN fault_injected THEN 1 ELSE 0 END)").alias("fault_any"),
    )
    .select(
        col("w.start").alias("window_start"),
        col("w.end").alias("window_end"),
        "entity_id", "kpi_name", "region", "slice",
        "n", "mean", "stddev", "min", "max", "p50", "p95",
        "fault_any",
    )
    .withColumn("dt", date_format(col("window_start"), "yyyy-MM-dd"))
    .withColumn("hr", date_format(col("window_start"), "HH"))
)

features_query = (
    features.writeStream
    .format("parquet")
    .option("path", FEATURES_PATH)
    .option("checkpointLocation", CKPT_FEATURES)
    .partitionBy("dt", "hr")
    .outputMode("append")
    .start()
)

spark.streams.awaitAnyTermination()
