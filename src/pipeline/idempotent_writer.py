"""
Idempotent write layer.

Two independent guarantees stack here:
  1. Batch-level short-circuit: a `batch_id` that has already been committed
     to the tracker table causes the write to be skipped entirely (no scan,
     no merge cost — cheap and fast on retry).
  2. Row-level convergence: even if a batch were re-written, the MERGE is
     keyed on the record's natural key, so re-applying the same rows
     converges to the same state rather than duplicating them.

This two-layer approach mirrors how idempotency is actually handled in
production Delta pipelines — the ledger check avoids unnecessary compute,
the MERGE is the correctness backstop.
"""
from dataclasses import dataclass
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from pipeline.config import PipelineConfig
from pipeline.logger import get_logger

logger = get_logger(__name__)

BATCH_TRACKER_SCHEMA = StructType(
    [
        StructField("batch_id", StringType(), nullable=False),
        StructField("status", StringType(), nullable=False),
        StructField("committed_at", TimestampType(), nullable=False),
        StructField("row_count", StringType(), nullable=True),
    ]
)


@dataclass
class WriteResult:
    batch_id: str
    skipped: bool
    rows_merged: int
    reason: str


class IdempotentWriter:
    def __init__(self, spark: SparkSession, config: PipelineConfig):
        self.spark = spark
        self.config = config
        self._ensure_tracker_table()
        self._ensure_target_table()

    def _ensure_tracker_table(self):
        if not DeltaTable.isDeltaTable(self.spark, str(self.config.batch_tracker_path)):
            empty_df = self.spark.createDataFrame([], BATCH_TRACKER_SCHEMA)
            empty_df.write.format("delta").save(str(self.config.batch_tracker_path))

    def _ensure_target_table(self):
        # Target table is created lazily on first real write (schema inferred
        # from the first batch); nothing to do here beyond directory setup,
        # which PipelineConfig already handles.
        pass

    def _is_already_committed(self, batch_id: str) -> bool:
        tracker = self.spark.read.format("delta").load(str(self.config.batch_tracker_path))
        return tracker.filter((F.col("batch_id") == batch_id) & (F.col("status") == "COMMITTED")).count() > 0

    def _mark_committed(self, batch_id: str, row_count: int):
        record = self.spark.createDataFrame(
            [
                (
                    batch_id,
                    "COMMITTED",
                    datetime.now(timezone.utc),
                    str(row_count),
                )
            ],
            BATCH_TRACKER_SCHEMA,
        )

        record.write.format("delta").mode("append").save(
            str(self.config.batch_tracker_path)
        )

    def write_batch(self, batch_df: DataFrame, batch_id: str) -> WriteResult:
        if self._is_already_committed(batch_id):
            logger.info(
                f"batch {batch_id} already committed, skipping",
                extra={"fields": {"batch_id": batch_id, "status": "SKIPPED_DUPLICATE"}},
            )
            return WriteResult(batch_id=batch_id, skipped=True, rows_merged=0, reason="already_committed")

        # Deduplicate source rows using the same natural key
        # used by the Delta MERGE condition.
        deduplicated_df = batch_df.dropDuplicates(
            list(self.config.natural_key_cols)
        )

        row_count = deduplicated_df.count()
        target_exists = DeltaTable.isDeltaTable(self.spark, str(self.config.target_table_path))

        if not target_exists:
            deduplicated_df.write.format("delta").save(str(self.config.target_table_path))
        else:
            target = DeltaTable.forPath(self.spark, str(self.config.target_table_path))
            merge_condition = " AND ".join(
                f"target.{c} = source.{c}" for c in self.config.natural_key_cols
            )
            (
                target.alias("target")
                .merge(deduplicated_df.alias("source"), merge_condition)
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )

        self._mark_committed(batch_id, row_count)
        logger.info(
            f"batch {batch_id} committed",
            extra={"fields": {"batch_id": batch_id, "status": "COMMITTED", "row_count": row_count}},
        )
        return WriteResult(batch_id=batch_id, skipped=False, rows_merged=row_count, reason="written")
