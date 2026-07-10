"""Bronze ingestion: append raw micro-batch events with lineage metadata."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def prepare_bronze(df: DataFrame, batch_id: str, source_file: str = "") -> DataFrame:
    """Preserve source fields and add ingestion lineage columns."""
    return (df
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_source_file", F.lit(source_file))
        .withColumn("_ingested_at", F.current_timestamp()))

def write_bronze(df: DataFrame, path: str) -> None:
    """Append a prepared batch to Bronze Delta."""
    (df.write.format("delta").mode("append").save(path))
