"""
Validates the core claim of the project: replaying the same batch_id N times
never produces more rows than a single write, and target row counts stay
correct even under repeated MERGE re-application.
"""

import shutil

import pytest

from pipeline.config import PipelineConfig
from pipeline.idempotent_writer import IdempotentWriter
from pipeline.spark_session import get_spark


@pytest.fixture(scope="module")
def spark():
    s = get_spark("test-idempotent-writer")
    yield s
    s.stop()


@pytest.fixture
def config(tmp_path):
    cfg = PipelineConfig(base_path=tmp_path)
    yield cfg
    shutil.rmtree(tmp_path, ignore_errors=True)


def _sample_df(
    spark,
    batch_id: str,
    n: int = 50,
    start_offset: int = 0,
):
    rows = [
        {
            "event_id": f"{batch_id}-event-{i + start_offset}",
            "batch_id": batch_id,
            "device_id": f"device-{i % 10:03d}",
            "event_timestamp": (
                f"2026-01-01T00:"
                f"{(i + start_offset) // 60:02d}:"
                f"{(i + start_offset) % 60:02d}"
            ),
            "fuel_level": 50.0,
        }
        for i in range(n)
    ]

    return spark.createDataFrame(rows)


def test_single_write_lands_all_rows(spark, config):
    writer = IdempotentWriter(spark, config)
    df = _sample_df(spark, "batch-1", n=50)

    result = writer.write_batch(df, "batch-1")

    assert result.skipped is False
    assert result.rows_merged == 50

    target = (
        spark.read
        .format("delta")
        .load(str(config.target_table_path))
    )

    assert target.count() == 50


def test_replayed_batch_is_skipped_not_duplicated(spark, config):
    writer = IdempotentWriter(spark, config)
    df = _sample_df(spark, "batch-2", n=50)

    writer.write_batch(df, "batch-2")

    result_replay = writer.write_batch(
        df,
        "batch-2",
    )

    assert result_replay.skipped is True

    target = (
        spark.read
        .format("delta")
        .load(str(config.target_table_path))
    )

    assert target.count() == 50


def test_100_replay_retries_produce_zero_duplicates(
    spark,
    config,
):
    writer = IdempotentWriter(spark, config)
    df = _sample_df(spark, "batch-3", n=20)

    writer.write_batch(
        df,
        "batch-3",
    )

    for _ in range(100):
        writer.write_batch(
            df,
            "batch-3",
        )

    target = (
        spark.read
        .format("delta")
        .load(str(config.target_table_path))
    )

    assert target.count() == 20


def test_different_batches_accumulate_correctly(
    spark,
    config,
):
    writer = IdempotentWriter(spark, config)

    writer.write_batch(
        _sample_df(
            spark,
            "batch-a",
            n=30,
            start_offset=0,
        ),
        "batch-a",
    )

    writer.write_batch(
        _sample_df(
            spark,
            "batch-b",
            n=40,
            start_offset=30,
        ),
        "batch-b",
    )

    target = (
        spark.read
        .format("delta")
        .load(str(config.target_table_path))
    )

    assert target.count() == 70