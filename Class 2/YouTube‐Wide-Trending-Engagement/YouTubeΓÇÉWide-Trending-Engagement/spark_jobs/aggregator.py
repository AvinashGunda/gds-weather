#!/usr/bin/env python3
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, array_sort, collect_list

if len(sys.argv) != 3:
    print("Usage: bq_aggregator.py <GCP_PROJECT> <BQ_DATASET>")
    sys.exit(1)

PROJECT = sys.argv[1]
DATASET = sys.argv[2]

spark = (
    SparkSession.builder
    .appName("YT_BQ_Aggregator")
    # Iceberg catalog for reading curated tables
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.hadoop_catalog", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.hadoop_catalog.type", "hadoop")
    .config("spark.sql.catalog.hadoop_catalog.warehouse", "gs://yt-iceberg-warehouse/")
    .getOrCreate()
)

# 1) Build region_trending
dur = spark.read.format("iceberg") \
    .load("hadoop_catalog.default.trend_durations")
region_trend = (
    dur
    .groupBy("region", "window_start")
    .agg(array_sort(collect_list(col("video_id"))).alias("top_videos"))
)

# 2) engagement_ratios
eng = spark.read.format("iceberg") \
    .load("hadoop_catalog.default.engagement_ratios")
eng_ratio = eng.select("region", "window_start", "like_view_ratio")

# 3) comment_surge_alerts
sur = spark.read.format("iceberg") \
    .load("hadoop_catalog.default.comment_surges")
comment_surge = sur.select("region", "window_start", "comment_count")

# Write out as native BigQuery tables (overwrite mode)
(
    region_trend
    .write
    .format("bigquery")
    .option("project", PROJECT)
    .option("dataset", DATASET)
    .option("table", "region_trending")
    .option("temporaryGcsBucket", "bq-temp-gds")
    .mode("overwrite")
    .save()
)

(
    eng_ratio
    .write
    .format("bigquery")
    .option("project", PROJECT)
    .option("dataset", DATASET)
    .option("table", "engagement_ratios")
    .option("temporaryGcsBucket", "bq-temp-gds")
    .mode("overwrite")
    .save()
)

(
    comment_surge
    .write
    .format("bigquery")
    .option("project", PROJECT)
    .option("dataset", DATASET)
    .option("table", "comment_surge_alerts")
    .option("temporaryGcsBucket", "bq-temp-gds")
    .mode("overwrite")
    .save()
)

spark.stop()