import pytest
pytest.importorskip("pyspark")
from pipeline.bronze_ingestion import prepare_bronze
from pipeline.silver_transform import transform_silver
from pipeline.gold_aggregation import build_device_metrics

def test_medallion_functions_are_callable():
    assert callable(prepare_bronze)
    assert callable(transform_silver)
    assert callable(build_device_metrics)
