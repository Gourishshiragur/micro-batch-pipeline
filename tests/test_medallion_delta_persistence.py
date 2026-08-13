from pathlib import Path

from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)

from pipeline.bronze_ingestion import prepare_bronze
from pipeline.bronze_ingestion import write_bronze
from pipeline.gold_aggregation import build_device_metrics
from pipeline.silver_transform import transform_silver
from pipeline.spark_session import get_spark


def test_medallion_delta_persistence(tmp_path):
    spark = get_spark("test-medallion-delta")

    try:
        bronze_path = str(Path(tmp_path) / "bronze")
        silver_path = str(Path(tmp_path) / "silver")
        gold_path = str(Path(tmp_path) / "gold")

        schema = StructType([
            StructField("event_id", StringType(), False),
            StructField("batch_id", StringType(), False),
            StructField("device_id", StringType(), False),
            StructField("event_timestamp", StringType(), False),
            StructField("fuel_level", DoubleType(), True),
        ])

        source_df = spark.createDataFrame(
            [
                (
                    "event-1",
                    "batch-1",
                    "device-001",
                    "2026-01-01T10:00:00",
                    50.0,
                ),
                (
                    "event-2",
                    "batch-1",
                    "device-002",
                    "2026-01-01T10:05:00",
                    75.0,
                ),
            ],
            schema,
        )

        # -------------------------
        # Bronze
        # -------------------------
        bronze_df = prepare_bronze(
            source_df,
            batch_id="batch-1",
            source_file="batch_batch-1.json",
        )

        write_bronze(bronze_df, bronze_path)

        persisted_bronze = (
            spark.read
            .format("delta")
            .load(bronze_path)
        )

        assert persisted_bronze.count() == 2
        assert "_batch_id" in persisted_bronze.columns
        assert "_source_file" in persisted_bronze.columns
        assert "_ingested_at" in persisted_bronze.columns

        # -------------------------
        # Silver
        # -------------------------
        silver_df = transform_silver(persisted_bronze)

        (
            silver_df.write
            .format("delta")
            .mode("overwrite")
            .save(silver_path)
        )

        persisted_silver = (
            spark.read
            .format("delta")
            .load(silver_path)
        )

        assert persisted_silver.count() == 2

        # -------------------------
        # Gold
        # -------------------------
        gold_df = build_device_metrics(persisted_silver)

        (
            gold_df.write
            .format("delta")
            .mode("overwrite")
            .save(gold_path)
        )

        persisted_gold = (
            spark.read
            .format("delta")
            .load(gold_path)
        )

        assert persisted_gold.count() == 2

        gold_rows = {
            row["device_id"]: row
            for row in persisted_gold.collect()
        }

        assert gold_rows["DEVICE-001"]["event_count"] == 1
        assert gold_rows["DEVICE-002"]["event_count"] == 1

    finally:
        spark.stop()