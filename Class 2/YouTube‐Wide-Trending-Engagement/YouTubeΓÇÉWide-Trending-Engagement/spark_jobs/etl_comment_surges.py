# etl_comment_surges.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import window, count
from pyspark.sql.functions import col
from pyspark.sql.types import *

GCS_WAREHOUSE = "gs://yt-iceberg-warehouse/"

spark = (SparkSession.builder
    .appName("YTCommentSurgeETL")
    .config("spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.hadoop_catalog",
            "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.hadoop_catalog.type", "hadoop")
    .config("spark.sql.catalog.hadoop_catalog.warehouse", GCS_WAREHOUSE)
    .getOrCreate()
)

raw = spark.read.format("iceberg").load("hadoop_catalog.default.raw_events")
comments = raw.filter((col("type")=="engagement") & (col("event_type")=="comment"))

# count comments per region per minute
surge = (comments
    .withWatermark("event_timestamp","5 minutes")
    .groupBy(
      col("region"),
      window("event_timestamp","1 minute").alias("minute")
    )
    .agg(count("*").alias("comment_count"))
    .filter(col("comment_count") > 100)  # threshold
    .select(
      col("region"),
      col("minute.start").alias("window_start"),
      col("comment_count")
    )
)

(surge.write
    .format("iceberg")
    .mode("overwrite")
    .saveAsTable("hadoop_catalog.default.comment_surges")
)