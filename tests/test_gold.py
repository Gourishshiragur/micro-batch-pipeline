from datetime import datetime
from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from pipeline.gold_aggregation import build_device_metrics
from pipeline.spark_session import get_spark


def test_gold_builds_device_metrics():
    spark = get_spark("test-gold")

    try:
        schema = StructType([
            StructField("event_id", StringType(), False),
            StructField("device_id", StringType(), False),
            StructField("event_timestamp", TimestampType(), False),
            StructField("_batch_id", StringType(), False),
        ])
        rows = [
            (
                "event-1",
                "DEVICE-001",
                datetime(2026, 1, 1, 10, 0, 0),
                "batch-1",
            ),
            (
                "event-2",
                "DEVICE-001",
                datetime(2026, 1, 1, 10, 5, 0),
                "batch-1",
            ),
            (
                "event-3",
                "DEVICE-001",
                datetime(2026, 1, 1, 10, 10, 0),
                "batch-2",
            ),
            (
                "event-4",
                "DEVICE-002",
                datetime(2026, 1, 1, 11, 0, 0),
                "batch-2",
            ),
        ]

        df = spark.createDataFrame(
            rows,
            schema=schema,
        )

        result = build_device_metrics(df)

        records = {
            row["device_id"]: row
            for row in result.collect()
        }

        assert records["DEVICE-001"]["event_count"] == 3
        assert str(
            records["DEVICE-001"]["latest_event_timestamp"]
        ) == "2026-01-01 10:10:00"
        assert records["DEVICE-001"]["processed_batch_count"] == 2

        assert records["DEVICE-002"]["event_count"] == 1
        assert records["DEVICE-002"]["processed_batch_count"] == 1

    finally:
        spark.stop()