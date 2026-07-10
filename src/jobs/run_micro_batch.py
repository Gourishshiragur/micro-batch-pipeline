"""
End-to-end micro-batch job:
  1. discovers batch files in the landing zone
  2. runs each batch through a dependency-ordered task DAG
     (validate -> write -> reconcile), with retry on task failure
  3. is safe to re-run in full: already-committed batch_ids are skipped
     by the idempotent writer regardless of how many times this script runs

Usage:
    python src/jobs/run_micro_batch.py --simulate-failures 2
"""
import argparse
import glob
import json
import random
from pathlib import Path

from pyspark.sql import DataFrame

from pipeline.config import PipelineConfig
from pipeline.dependency_executor import DependencyExecutor
from pipeline.idempotent_writer import IdempotentWriter
from pipeline.logger import get_logger
from pipeline.reconciliation import reconcile_batch
from pipeline.spark_session import get_spark

logger = get_logger(__name__)


def discover_batches(config: PipelineConfig):
    """Groups landing-zone files by batch_id (a replayed batch shares the same batch_id)."""
    files = glob.glob(str(config.landing_path / "batch_*.json"))
    by_batch_id = {}
    for f in files:
        with open(f) as fh:
            first_line = fh.readline()
            if not first_line:
                continue
            batch_id = json.loads(first_line)["batch_id"]
        by_batch_id.setdefault(batch_id, []).append(f)
    return by_batch_id


def load_batch_df(spark, file_paths) -> DataFrame:
    return spark.read.json(file_paths)


def process_batch(spark, config: PipelineConfig, writer: IdempotentWriter, batch_id: str, file_paths, simulate_failure_chance: float):
    executor = DependencyExecutor(config, batch_id)
    state = {}

    def validate():
        df = load_batch_df(spark, file_paths)
        if df.count() == 0:
            raise ValueError(f"empty batch {batch_id}")
        state["df"] = df
        if random.random() < simulate_failure_chance:
            raise RuntimeError("simulated transient failure during validation")

    def write():
        writer.write_batch(state["df"], batch_id)
        if random.random() < simulate_failure_chance:
            raise RuntimeError("simulated transient failure during write")

    def reconcile():
        reconcile_batch(spark, config, state["df"], batch_id)

    executor.add_task("validate", validate)
    executor.add_task("write", write, depends_on=["validate"])
    executor.add_task("reconcile", reconcile, depends_on=["write"])
    executor.run()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--simulate-failures", type=float, default=0, help="probability [0-1] a task fails once before succeeding on retry; pass e.g. 2 to mean 0.2")
    args = parser.parse_args()

    failure_chance = args.simulate_failures / 10 if args.simulate_failures > 1 else args.simulate_failures

    config = PipelineConfig()
    spark = get_spark()
    writer = IdempotentWriter(spark, config)

    batches = discover_batches(config)
    logger.info(f"discovered {len(batches)} unique batch_ids in landing zone")

    for batch_id, file_paths in batches.items():
        process_batch(spark, config, writer, batch_id, file_paths, failure_chance)

    spark.stop()


if __name__ == "__main__":
    main()
