# stream_to_iceberg.py

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import *

PROJECT        = "mythic-aloe-457912-d5"
GCS_WAREHOUSE  = "gs://yt-iceberg-warehouse"
# we'll expect two subfolders under `incoming/`: trend_updates/ and engagement_events/
TREND_PATH     = f"{GCS_WAREHOUSE}/incoming/trend_updates/*"
ENGAGE_PATH    = f"{GCS_WAREHOUSE}/incoming/engagement_events/*"

spark = (
    SparkSession.builder
      .appName("YTTrendFileStreaming")
      # Iceberg setup
      .config("spark.sql.extensions",
              "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
      .config("spark.sql.catalog.hadoop_catalog",
              "org.apache.iceberg.spark.SparkCatalog")
      .config("spark.sql.catalog.hadoop_catalog.type", "hadoop")
      .config("spark.sql.catalog.hadoop_catalog.warehouse", GCS_WAREHOUSE)
      .getOrCreate()
)

# unified schema for both event types
schema = StructType([
    StructField("type", StringType()),
    StructField("region", StringType()),
    StructField("video_id", StringType()),
    StructField("rank", IntegerType()),
    StructField("view_count", IntegerType()),
    StructField("like_count", IntegerType()),
    StructField("dislike_count", IntegerType()),
    StructField("comment_count", IntegerType()),
    StructField("user_id", StringType()),
    StructField("event_type", StringType()),
    StructField("comment_text", StringType()),
    StructField("ts", StringType())
])

# read the two streams of JSON files
trend_stream = (
    spark.readStream
         .schema(schema)
         .option("maxFilesPerTrigger", 1)
         .json(TREND_PATH)
)

engage_stream = (
    spark.readStream
         .schema(schema)
         .option("maxFilesPerTrigger", 1)
         .json(ENGAGE_PATH)
)

# union, cast the timestamp, and write to Iceberg
raw = (trend_stream.unionByName(engage_stream, allowMissingColumns=True)
           .withColumn("event_timestamp", col("ts").cast("timestamp")))


# debug_q = (
#     raw.writeStream
#           .format("console")
#           .outputMode("append")
#           .option("truncate", False)
#           .start()
# )

# debug_q.awaitTermination()

query = (
    raw.writeStream
       .format("iceberg")
       .outputMode("append")
       .option("checkpointLocation", f"{GCS_WAREHOUSE}/checkpoints/raw_events")
       .toTable("hadoop_catalog.default.raw_events")
)

query.awaitTermination()