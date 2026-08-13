from pyspark.sql.types import StringType, StructField, StructType

from pipeline.bronze_ingestion import prepare_bronze
from pipeline.spark_session import get_spark


def test_bronze_adds_lineage_metadata():
    spark = get_spark("test-bronze")

    try:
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
                )
            ],
            schema,
        )

        result = prepare_bronze(
            df,
            batch_id="batch-1",
            source_file="batch_batch-1.json",
        )

        assert "_batch_id" in result.columns
        assert "_source_file" in result.columns
        assert "_ingested_at" in result.columns

        row = result.first()

        assert row["_batch_id"] == "batch-1"
        assert row["_source_file"] == "batch_batch-1.json"
        assert row["_ingested_at"] is not None

        # Original source columns must be preserved.
        assert row["event_id"] == "event-1"
        assert row["device_id"] == "device-001"

    finally:
        spark.stop()