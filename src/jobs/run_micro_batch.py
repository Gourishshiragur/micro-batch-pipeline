"""
End-to-end micro-batch pipeline.

Flow:
    landing
      -> validate
      -> Bronze
      -> Silver
      -> Gold
      -> idempotent target write
      -> reconciliation

The dependency executor provides task ordering and retry behaviour.
Batch-level idempotency is handled by IdempotentWriter.

Local execution can simulate an ADF-triggered single batch with:

    PYTHONPATH=src python src/jobs/run_micro_batch.py \
        --batch-id <BATCH_ID> \
        --base-path data

Failure simulation:

    PYTHONPATH=src python src/jobs/run_micro_batch.py \
        --simulate-failures 2
"""

import argparse
import glob
import json
import random
from pathlib import Path

from pyspark.sql import DataFrame

from pipeline.bronze_ingestion import prepare_bronze
from pipeline.bronze_ingestion import write_bronze
from pipeline.config import PipelineConfig
from pipeline.dependency_executor import DependencyExecutor
from pipeline.gold_ingestion import write_gold
from pipeline.idempotent_writer import IdempotentWriter
from pipeline.logger import get_logger
from pipeline.reconciliation import reconcile_batch
from pipeline.silver_ingestion import write_silver
from pipeline.silver_transform import transform_silver
from pipeline.spark_session import get_spark


logger = get_logger(__name__)


def discover_batches(config: PipelineConfig):
    """Group landing files by the batch_id contained in each file."""
    files = glob.glob(
        str(config.landing_path / "batch_*.json")
    )

    by_batch_id = {}

    for file_path in files:
        with open(file_path) as fh:
            first_line = fh.readline()

        if not first_line:
            continue

        batch_id = json.loads(first_line)["batch_id"]
        by_batch_id.setdefault(
            batch_id,
            []
        ).append(file_path)

    return by_batch_id


def load_batch_df(
    spark,
    file_paths,
) -> DataFrame:
    """Load all files belonging to one logical batch."""
    return spark.read.json(file_paths)


def process_batch(
    spark,
    config: PipelineConfig,
    writer: IdempotentWriter,
    batch_id: str,
    file_paths,
    simulate_failure_chance: float,
):
    """
    Process one logical batch through the task DAG.

    DAG:

        validate
            ↓
        bronze
            ↓
        silver
            ↓
        gold
            ↓
        write
            ↓
        reconcile
    """

    executor = DependencyExecutor(
        config,
        batch_id,
    )

    state = {}

    # ------------------------------------------------------------------
    # VALIDATION
    # ------------------------------------------------------------------

    def validate():
        df = load_batch_df(
            spark,
            file_paths,
        )

        if df.count() == 0:
            raise ValueError(
                f"empty batch {batch_id}"
            )

        required_columns = {
            "event_id",
            "batch_id",
            "device_id",
            "event_timestamp",
        }

        missing = sorted(
            required_columns - set(df.columns)
        )

        if missing:
            raise ValueError(
                f"batch {batch_id} missing required columns: {missing}"
            )

        state["source_df"] = df

        if random.random() < simulate_failure_chance:
            raise RuntimeError(
                "simulated transient failure during validation"
            )

    # ------------------------------------------------------------------
    # BRONZE
    # ------------------------------------------------------------------

    def bronze():
        source_df = state["source_df"]

        bronze_df = prepare_bronze(
            source_df,
            batch_id=batch_id,
            source_file=",".join(file_paths),
        )

        write_bronze(
            bronze_df,
            str(config.bronze_path),
        )

        state["bronze_df"] = bronze_df

        logger.info(
            f"batch {batch_id} Bronze written",
            extra={
                "fields": {
                    "batch_id": batch_id,
                    "layer": "bronze",
                    "rows": bronze_df.count(),
                }
            },
        )

        if random.random() < simulate_failure_chance:
            raise RuntimeError(
                "simulated transient failure during Bronze"
            )

    # ------------------------------------------------------------------
    # SILVER
    # ------------------------------------------------------------------

    def silver():
        silver_df = transform_silver(
            state["bronze_df"]
        )

        write_silver(
            silver_df,
            str(config.silver_path),
        )

        state["silver_df"] = silver_df

        logger.info(
            f"batch {batch_id} Silver written",
            extra={
                "fields": {
                    "batch_id": batch_id,
                    "layer": "silver",
                    "rows": silver_df.count(),
                }
            },
        )

        if random.random() < simulate_failure_chance:
            raise RuntimeError(
                "simulated transient failure during Silver"
            )

    # ------------------------------------------------------------------
    # GOLD
    # ------------------------------------------------------------------

    def gold():
        """
        Gold is cumulative.

        Rebuild Gold from the complete persisted Silver state rather
        than only the current micro-batch.
        """

        full_silver_df = (
            spark.read
            .format("delta")
            .load(str(config.silver_path))
        )

        gold_df = write_gold(
            full_silver_df,
            str(config.gold_path),
        )

        state["gold_df"] = gold_df

        logger.info(
            f"batch {batch_id} Gold written",
            extra={
                "fields": {
                    "batch_id": batch_id,
                    "layer": "gold",
                    "rows": gold_df.count(),
                }
            },
        )

        if random.random() < simulate_failure_chance:
            raise RuntimeError(
                "simulated transient failure during Gold"
            )

    # ------------------------------------------------------------------
    # IDEMPOTENT TARGET WRITE
    # ------------------------------------------------------------------

    def write():
        """
        Persist the canonical event-level target using
        the idempotent writer.
        """

        result = writer.write_batch(
            state["silver_df"],
            batch_id,
        )

        state["write_result"] = result

        logger.info(
            f"batch {batch_id} target write complete",
            extra={
                "fields": {
                    "batch_id": batch_id,
                    "skipped": result.skipped,
                    "rows_merged": result.rows_merged,
                    "reason": result.reason,
                }
            },
        )

        if random.random() < simulate_failure_chance:
            raise RuntimeError(
                "simulated transient failure during target write"
            )

    # ------------------------------------------------------------------
    # RECONCILIATION
    # ------------------------------------------------------------------

    def reconcile():
        reconcile_batch(
            spark,
            config,
            state["silver_df"],
            batch_id,
        )

    # ------------------------------------------------------------------
    # TASK DAG
    # ------------------------------------------------------------------

    executor.add_task(
        "validate",
        validate,
    )

    executor.add_task(
        "bronze",
        bronze,
        depends_on=["validate"],
    )

    executor.add_task(
        "silver",
        silver,
        depends_on=["bronze"],
    )

    executor.add_task(
        "gold",
        gold,
        depends_on=["silver"],
    )

    executor.add_task(
        "write",
        write,
        depends_on=["gold"],
    )

    executor.add_task(
        "reconcile",
        reconcile,
        depends_on=["write"],
    )

    executor.run()


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--base-path",
        type=str,
        default=None,
        help=(
            "Pipeline base path. "
            "Defaults to MICRO_BATCH_BASE_PATH or data."
        ),
    )

    parser.add_argument(
        "--batch-id",
        type=str,
        default=None,
        help=(
            "Process only this batch_id, simulating "
            "an ADF-triggered single batch."
        ),
    )

    parser.add_argument(
        "--simulate-failures",
        type=float,
        default=0,
        help=(
            "failure probability [0-1]; values >1 are divided by 10 "
            "(e.g. 2 means 0.2)"
        ),
    )

    args = parser.parse_args()

    failure_chance = (
        args.simulate_failures / 10
        if args.simulate_failures > 1
        else args.simulate_failures
    )

    # --------------------------------------------------------------
    # Configuration
    # --------------------------------------------------------------

    if args.base_path:
        config = PipelineConfig(
            base_path=Path(args.base_path)
        )
    else:
        config = PipelineConfig()

    # --------------------------------------------------------------
    # Spark
    # --------------------------------------------------------------

    spark = get_spark()

    writer = IdempotentWriter(
        spark,
        config,
    )

    try:
        # ----------------------------------------------------------
        # Discover logical batches
        # ----------------------------------------------------------

        batches = discover_batches(
            config
        )

        # ----------------------------------------------------------
        # Optional ADF-style single-batch filtering
        # ----------------------------------------------------------

        if args.batch_id:

            if args.batch_id not in batches:
                raise ValueError(
                    f"batch_id {args.batch_id} not found in "
                    f"{config.landing_path}"
                )

            batches = {
                args.batch_id: batches[
                    args.batch_id
                ]
            }

        logger.info(
            f"discovered {len(batches)} batch_ids "
            f"in landing zone"
        )

        # ----------------------------------------------------------
        # Process batches
        # ----------------------------------------------------------

        for batch_id, file_paths in batches.items():

            process_batch(
                spark,
                config,
                writer,
                batch_id,
                file_paths,
                failure_chance,
            )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()