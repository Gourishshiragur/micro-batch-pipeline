"""Bronze ingestion: replay-safe raw micro-batch events with lineage."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from delta.tables import DeltaTable


def prepare_bronze(
    df: DataFrame,
    batch_id: str,
    source_file: str = "",
) -> DataFrame:
    """Preserve source fields and add ingestion lineage columns."""
    return (
        df
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_source_file", F.lit(source_file))
        .withColumn("_ingested_at", F.current_timestamp())
    )


def write_bronze(df: DataFrame, path: str) -> None:
    """
    Write a micro-batch to Bronze using event_id as the replay key.

    Existing event_ids are left unchanged.
    New event_ids are inserted.
    """

    if "event_id" not in df.columns:
        raise ValueError("Bronze requires event_id")

    # Protect against duplicate event_ids inside the same incoming batch.
    source_df = df.dropDuplicates(["event_id"])

    if not DeltaTable.isDeltaTable(
        df.sparkSession,
        path,
    ):
        (
            source_df.write
            .format("delta")
            .mode("append")
            .save(path)
        )
        return

    target = DeltaTable.forPath(
        df.sparkSession,
        path,
    )

    (
        target.alias("target")
        .merge(
            source_df.alias("source"),
            "target.event_id = source.event_id",
        )
        .whenNotMatchedInsertAll()
        .execute()
    )