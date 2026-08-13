from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)

from pipeline.bronze_ingestion import prepare_bronze
from pipeline.gold_aggregation import build_device_metrics
from pipeline.silver_transform import transform_silver
from pipeline.spark_session import get_spark


def test_bronze_silver_gold_end_to_end():
    spark = get_spark("test-medallion-integration")

    try:
        schema = StructType([
            StructField("event_id", StringType(), False),
            StructField("batch_id", StringType(), False),
            StructField("device_id", StringType(), True),
            StructField("event_timestamp", StringType(), True),
            StructField("fuel_level", DoubleType(), True),
        ])

        source_rows = [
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
                "device-001",
                "2026-01-02T10:00:00",
                60.0,
            ),
            (
                "event-3",
                "batch-2",
                "device-002",
                "2026-01-02T11:00:00",
                75.0,
            ),
        ]

        source_df = spark.createDataFrame(source_rows, schema)

        # Bronze
        bronze_df = prepare_bronze(
            source_df,
            batch_id="batch-1",
            source_file="batch_batch-1.json",
        )

        assert "_batch_id" in bronze_df.columns
        assert "_source_file" in bronze_df.columns
        assert "_ingested_at" in bronze_df.columns

        # Silver
        silver_df = transform_silver(bronze_df)

        # event-1 appears twice in the source but must become one Silver row.
        assert silver_df.count() == 3

        silver_rows = silver_df.collect()

        event_1 = next(
            row for row in silver_rows
            if row["event_id"] == "event-1"
        )

        # Latest event_timestamp for event-1 must survive deduplication.
        assert str(event_1["event_timestamp"]) == "2026-01-01 10:01:00"

        # Device normalization
        assert event_1["device_id"] == "DEVICE-001"

        # Gold
        gold_df = build_device_metrics(silver_df)

        gold = {
            row["device_id"]: row
            for row in gold_df.collect()
        }

        assert gold["DEVICE-001"]["event_count"] == 2
        assert gold["DEVICE-002"]["event_count"] == 1

        assert gold["DEVICE-001"]["processed_batch_count"] == 1

    finally:
        spark.stop()