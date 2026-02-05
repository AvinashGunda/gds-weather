# etl_trend_duration.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import window, min, max
from pyspark.sql.functions import col
from pyspark.sql.types import *

GCS_WAREHOUSE = "gs://yt-iceberg-warehouse/"

spark = (SparkSession.builder
    .appName("YTTrendDurationETL")
    .config("spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.hadoop_catalog",
            "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.hadoop_catalog.type", "hadoop")
    .config("spark.sql.catalog.hadoop_catalog.warehouse", GCS_WAREHOUSE)
    .getOrCreate()
)

raw = spark.read.format("iceberg").load("hadoop_catalog.default.raw_events")

# Only trend_update events
trends = raw.filter(col("type") == "trend_update")

# Compute per-region/video per-minute snapshot count → proxy for duration
dur = (trends
    .withWatermark("event_timestamp", "5 minutes")
    .groupBy(
       col("region"),
       col("video_id"),
       window("event_timestamp", "1 minute").alias("minute")
    )
    .agg(
      min("event_timestamp").alias("start_time"),
      max("event_timestamp").alias("end_time")
    )
    .select(
      col("region"),
      col("video_id"),
      col("minute.start").alias("window_start"),
      (col("end_time").cast("long") - col("start_time").cast("long")).alias("duration_sec")
    )
)

(dur.write
    .format("iceberg")
    .mode("overwrite")
    .saveAsTable("hadoop_catalog.default.trend_durations")
)