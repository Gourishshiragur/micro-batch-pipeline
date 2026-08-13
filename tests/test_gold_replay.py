from datetime import datetime

from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from pipeline.gold_ingestion import write_gold
from pipeline.spark_session import get_spark


def test_gold_rebuilds_cumulative_metrics(tmp_path):
    spark = get_spark("test-gold-replay")

    try:
        gold_path = str(tmp_path / "gold")

        schema = StructType([
            StructField("event_id", StringType(), False),
            StructField("device_id", StringType(), False),
            StructField("event_timestamp", TimestampType(), False),
            StructField("_batch_id", StringType(), False),
        ])

        silver_batch_a = spark.createDataFrame(
            [
                (
                    "event-1",
                    "DEVICE-001",
                    datetime(2026, 1, 1, 10, 0),
                    "batch-a",
                ),
                (
                    "event-2",
                    "DEVICE-001",
                    datetime(2026, 1, 1, 10, 5),
                    "batch-a",
                ),
            ],
            schema,
        )

        # First Gold state.
        gold_a = write_gold(
            silver_batch_a,
            gold_path,
        )

        rows_a = {
            r["device_id"]: r
            for r in gold_a.collect()
        }

        assert rows_a["DEVICE-001"]["event_count"] == 2
        assert rows_a["DEVICE-001"]["processed_batch_count"] == 1

        # Simulate complete Silver state after Batch B.
        silver_all = spark.createDataFrame(
            [
                (
                    "event-1",
                    "DEVICE-001",
                    datetime(2026, 1, 1, 10, 0),
                    "batch-a",
                ),
                (
                    "event-2",
                    "DEVICE-001",
                    datetime(2026, 1, 1, 10, 5),
                    "batch-a",
                ),
                (
                    "event-3",
                    "DEVICE-001",
                    datetime(2026, 1, 1, 11, 0),
                    "batch-b",
                ),
                (
                    "event-4",
                    "DEVICE-002",
                    datetime(2026, 1, 1, 11, 5),
                    "batch-b",
                ),
            ],
            schema,
        )

        gold_all = write_gold(
            silver_all,
            gold_path,
        )

        rows_all = {
            r["device_id"]: r
            for r in gold_all.collect()
        }

        assert rows_all["DEVICE-001"]["event_count"] == 3
        assert rows_all["DEVICE-001"]["processed_batch_count"] == 2

        assert rows_all["DEVICE-002"]["event_count"] == 1
        assert rows_all["DEVICE-002"]["processed_batch_count"] == 1

        # Replay: rebuild Gold from the same authoritative Silver state.
        gold_replay = write_gold(
            silver_all,
            gold_path,
        )

        rows_replay = {
            r["device_id"]: r
            for r in gold_replay.collect()
        }

        assert rows_replay["DEVICE-001"]["event_count"] == 3
        assert rows_replay["DEVICE-002"]["event_count"] == 1

    finally:
        spark.stop()