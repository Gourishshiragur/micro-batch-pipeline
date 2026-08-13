from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)

from pipeline.silver_transform import transform_silver
from pipeline.spark_session import get_spark


def test_silver_transforms_and_deduplicates():
    spark = get_spark("test-silver-transform")

    try:
        schema = StructType([
            StructField("event_id", StringType(), False),
            StructField("batch_id", StringType(), False),
            StructField("device_id", StringType(), True),
            StructField("event_timestamp", StringType(), True),
            StructField("fuel_level", DoubleType(), True),
        ])

        rows = [
            (
                "event-1",
                "batch-1",
                " device-001 ",
                "2026-01-01T10:00:00",
                50.0,
            ),
            (
                "event-1",
                "batch-1",
                " device-001 ",
                "2026-01-01T10:01:00",
                49.0,
            ),
            (
                "event-2",
                "batch-1",
                "device-002",
                "2026-01-01T10:02:00",
                75.0,
            ),
        ]

        df = spark.createDataFrame(rows, schema)

        result = transform_silver(df)

        assert result.count() == 2

        records = result.collect()

        ids = {r["event_id"] for r in records}
        assert ids == {"event-1", "event-2"}

        device_ids = {r["device_id"] for r in records}
        assert "DEVICE-001" in device_ids

        event_1 = next(r for r in records if r["event_id"] == "event-1")
        assert str(event_1["event_timestamp"]) == "2026-01-01 10:01:00"

    finally:
        spark.stop()