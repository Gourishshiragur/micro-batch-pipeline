from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
)

from pipeline.bronze_ingestion import prepare_bronze
from pipeline.bronze_ingestion import write_bronze
from pipeline.spark_session import get_spark


def test_bronze_replay_does_not_duplicate_events(tmp_path):
    spark = get_spark("test-bronze-replay")

    try:
        bronze_path = str(tmp_path / "bronze")

        schema = StructType([
            StructField("event_id", StringType(), False),
            StructField("batch_id", StringType(), False),
            StructField("device_id", StringType(), False),
            StructField("event_timestamp", StringType(), False),
        ])

        df = spark.createDataFrame(
            [
                (
                    "event-1",
                    "batch-1",
                    "device-001",
                    "2026-01-01T10:00:00",
                ),
                (
                    "event-2",
                    "batch-1",
                    "device-002",
                    "2026-01-01T10:01:00",
                ),
            ],
            schema,
        )

        bronze_df = prepare_bronze(
            df,
            batch_id="batch-1",
            source_file="batch-1.json",
        )

        # First delivery.
        write_bronze(bronze_df, bronze_path)

        first_count = (
            spark.read
            .format("delta")
            .load(bronze_path)
            .count()
        )

        assert first_count == 2

        # Exact replay.
        replay_df = prepare_bronze(
            df,
            batch_id="batch-1",
            source_file="batch-1_replay.json",
        )

        write_bronze(replay_df, bronze_path)

        second_count = (
            spark.read
            .format("delta")
            .load(bronze_path)
            .count()
        )

        assert second_count == 2

    finally:
        spark.stop()