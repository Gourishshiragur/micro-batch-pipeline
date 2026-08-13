# Databricks notebook source
# MAGIC %md
# MAGIC # 06 — End-to-End Orchestrator
# MAGIC Runs Bronze → Silver → Gold → Reconciliation in dependency order.
# COMMAND ----------
dbutils.widgets.text("batch_id", "", "Batch ID")
dbutils.widgets.text(
    "base_path",
    "/Volumes/main/default/micro_batch",
    "Pipeline Base Path"
)

batch_id = dbutils.widgets.get("batch_id")
base_path = dbutils.widgets.get("base_path")

assert batch_id, "batch_id is required"
assert base_path, "base_path is required"

args = {
    "batch_id": batch_id,
    "base_path": base_path,
}
