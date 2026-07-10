"""
Post-write reconciliation: validates that what landed matches what was
intended to land, and writes an auditable JSONL log entry per batch.

Two checks:
  - row_count_match: source batch rows (post-dedup on natural key) vs.
    rows now present in target for that batch_id's key set
  - checksum_match: aggregate hash of natural-key columns, to catch
    silent corruption/reordering that a row count alone would miss
"""
import json
from dataclasses import asdict, dataclass
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline.config import PipelineConfig
from pipeline.logger import get_logger

logger = get_logger(__name__)


@dataclass
class ReconciliationResult:
    batch_id: str
    source_row_count: int
    target_row_count: int
    row_count_match: bool
    source_checksum: str
    target_checksum: str
    checksum_match: bool
    passed: bool
    checked_at: str


def _checksum(df: DataFrame, key_cols: tuple) -> str:
    if df.count() == 0:
        return "empty"
    row = df.select(F.sha2(F.concat_ws("||", *key_cols), 256).alias("h")).agg(
        F.sort_array(F.collect_list("h")).alias("sorted_hashes")
    ).collect()[0]
    combined = "".join(row["sorted_hashes"])
    return combined[:16] if combined else "empty"


def reconcile_batch(
    spark: SparkSession,
    config: PipelineConfig,
    source_df: DataFrame,
    batch_id: str,
) -> ReconciliationResult:
    source_deduped = source_df.dropDuplicates(list(config.natural_key_cols))
    target_df = spark.read.format("delta").load(str(config.target_table_path))

    # only compare the slice of target rows that belong to this batch's keys
    key_cols = list(config.natural_key_cols)
    target_slice = target_df.join(source_deduped.select(*key_cols), on=key_cols, how="inner")

    source_count = source_deduped.count()
    target_count = target_slice.count()

    source_checksum = _checksum(source_deduped, config.natural_key_cols)
    target_checksum = _checksum(target_slice, config.natural_key_cols)

    result = ReconciliationResult(
        batch_id=batch_id,
        source_row_count=source_count,
        target_row_count=target_count,
        row_count_match=(source_count == target_count),
        source_checksum=source_checksum,
        target_checksum=target_checksum,
        checksum_match=(source_checksum == target_checksum),
        passed=(source_count == target_count and source_checksum == target_checksum),
        checked_at=datetime.now(timezone.utc).isoformat(),
    )

    with open(config.reconciliation_log_path, "a") as f:
        f.write(json.dumps(asdict(result)) + "\n")

    log_fn = logger.info if result.passed else logger.error
    log_fn(
        f"reconciliation {'passed' if result.passed else 'FAILED'} for batch {batch_id}",
        extra={"fields": {"batch_id": batch_id, "reconciliation_passed": result.passed}},
    )
    return result
