"""
Builds a local SparkSession with Delta Lake enabled.

In production this would instead attach to an existing Databricks cluster —
this factory function is the only place that would need to change.
"""
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def get_spark(app_name: str = "micro-batch-pipeline") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")  # keep local runs fast
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()
