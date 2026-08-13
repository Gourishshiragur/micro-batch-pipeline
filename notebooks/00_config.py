# Databricks notebook source
# MAGIC %md
# MAGIC # 00 — Configuration
# MAGIC Shared configuration for the Micro-Batch Medallion pipeline.
# COMMAND ----------

import sys
from pathlib import Path

sys.path.append("../src")

from pipeline.config import PipelineConfig


# ------------------------------------------------------------------
# Databricks parameters
# ------------------------------------------------------------------

dbutils.widgets.text(
    "batch_id",
    "",
    "Batch ID",
)

dbutils.widgets.text(
    "base_path",
    "/Volumes/main/default/micro_batch",
    "Pipeline Base Path",
)

batch_id = dbutils.widgets.get("batch_id")

if not batch_id:
    raise ValueError("batch_id is required")


base_path = dbutils.widgets.get("base_path")

if not base_path:
    raise ValueError("base_path is required")


# ------------------------------------------------------------------
# Shared application configuration
# ------------------------------------------------------------------

config = PipelineConfig(
    base_path=Path(base_path)
)


# ------------------------------------------------------------------
# Compatibility variables used by thin notebooks
# ------------------------------------------------------------------

landing_path = str(config.landing_path)
bronze_path = str(config.bronze_path)
silver_path = str(config.silver_path)
gold_path = str(config.gold_path)

print(
    {
        "batch_id": batch_id,
        "base_path": str(config.base_path),
        "landing_path": landing_path,
        "bronze_path": bronze_path,
        "silver_path": silver_path,
        "gold_path": gold_path,
        "natural_key": config.natural_key_cols,
    }
)