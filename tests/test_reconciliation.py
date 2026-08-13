import shutil

import pytest

from pipeline.config import PipelineConfig
from pipeline.idempotent_writer import IdempotentWriter
from pipeline.reconciliation import reconcile_batch
from pipeline.spark_session import get_spark


@pytest.fixture(scope="module")
def spark():
    s = get_spark("test-reconciliation")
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
    n: int = 20,
):
    rows = [
        {
            "event_id": f"{batch_id}-event-{i}",
            "batch_id": batch_id,
            "device_id": f"device-{i:03d}",
            "event_timestamp": (
                f"2026-01-01T00:00:{i % 60:02d}"
            ),
            "fuel_level": 40.0,
        }
        for i in range(n)
    ]

    return spark.createDataFrame(rows)


def test_reconciliation_passes_after_clean_write(
    spark,
    config,
):
    writer = IdempotentWriter(
        spark,
        config,
    )

    df = _sample_df(
        spark,
        "batch-r1",
        n=25,
    )

    writer.write_batch(
        df,
        "batch-r1",
    )

    result = reconcile_batch(
        spark,
        config,
        df,
        "batch-r1",
    )

    assert result.passed is True
    assert result.row_count_match is True
    assert result.checksum_match is True
    assert result.source_row_count == 25
    assert result.target_row_count == 25


def test_reconciliation_writes_audit_log(
    spark,
    config,
):
    writer = IdempotentWriter(
        spark,
        config,
    )

    df = _sample_df(
        spark,
        "batch-r2",
        n=10,
    )

    writer.write_batch(
        df,
        "batch-r2",
    )

    reconcile_batch(
        spark,
        config,
        df,
        "batch-r2",
    )

    assert config.reconciliation_log_path.exists()

    content = (
        config.reconciliation_log_path.read_text()
    )

    assert "batch-r2" in content