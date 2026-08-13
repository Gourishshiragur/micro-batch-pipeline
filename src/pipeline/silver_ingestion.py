"""Replay-safe Silver persistence."""

from delta.tables import DeltaTable
from pyspark.sql import DataFrame


def write_silver(df: DataFrame, path: str) -> None:
    """
    Persist Silver events using event_id as the idempotency key.

    Existing event_ids are not inserted again.
    New event_ids are inserted.
    """

    if "event_id" not in df.columns:
        raise ValueError("Silver requires event_id")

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
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )