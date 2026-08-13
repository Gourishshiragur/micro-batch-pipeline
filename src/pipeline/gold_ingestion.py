"""Gold persistence for cumulative device-level metrics."""

from pyspark.sql import DataFrame

from pipeline.gold_aggregation import build_device_metrics


def write_gold(
    silver_df: DataFrame,
    path: str,
) -> DataFrame:
    """
    Rebuild the Gold aggregate from the current Silver state.

    Gold is a derived business layer, so it is safe to replace the
    aggregate after Silver has been successfully persisted.
    """

    gold_df = build_device_metrics(silver_df)

    (
        gold_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(path)
    )

    return gold_df