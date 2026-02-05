# etl_engagement_ratio.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import window, sum as spark_sum
from pyspark.sql.functions import col
from pyspark.sql.types import *

GCS_WAREHOUSE = "gs://yt-iceberg-warehouse/"

spark = (SparkSession.builder
    .appName("YTEngagementRatioETL")
    .config("spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.hadoop_catalog",
            "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.hadoop_catalog.type", "hadoop")
    .config("spark.sql.catalog.hadoop_catalog.warehouse", GCS_WAREHOUSE)
    .getOrCreate()
)

raw = spark.read.format("iceberg").load("hadoop_catalog.default.raw_events")
eng  = raw.filter(col("type") == "engagement")

# roll up like/view ratio per region per minute
ratio = (eng
    .filter(col("event_type").isin("view", "like"))
    .withWatermark("event_timestamp", "5 minutes")
    .groupBy(
      col("region"),
      window("event_timestamp", "1 minute").alias("minute")
    )
    .agg(
      spark_sum((col("event_type")=="view").cast("integer")).alias("views"),
      spark_sum((col("event_type")=="like").cast("integer")).alias("likes")
    )
    .select(
      col("region"),
      col("minute.start").alias("window_start"),
      (col("likes")/col("views")).alias("like_view_ratio")
    )
)

(ratio.write
    .format("iceberg")
    .mode("overwrite")
    .saveAsTable("hadoop_catalog.default.engagement_ratios")
)