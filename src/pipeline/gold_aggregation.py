"""Gold business-ready device metrics."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def build_device_metrics(silver_df: DataFrame) -> DataFrame:
    return (silver_df
        .groupBy("device_id")
        .agg(F.count("*").alias("event_count"),
             F.max("event_timestamp").alias("latest_event_timestamp"),
             F.countDistinct("_batch_id").alias("processed_batch_count")))
