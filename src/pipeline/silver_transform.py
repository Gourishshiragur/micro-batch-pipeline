"""Silver transformations for validation, standardization and deduplication."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

REQUIRED_COLUMNS = ("event_id", "device_id", "event_timestamp")

def transform_silver(df: DataFrame) -> DataFrame:
    missing=[c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns: {missing}")
    cleaned=(df
        .filter(F.col("event_id").isNotNull())
        .filter(F.col("device_id").isNotNull())
        .withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
        .withColumn("device_id", F.upper(F.trim("device_id"))))
    w=Window.partitionBy("event_id").orderBy(F.col("event_timestamp").desc_nulls_last())
    return cleaned.withColumn("_rn",F.row_number().over(w)).filter("_rn = 1").drop("_rn")
