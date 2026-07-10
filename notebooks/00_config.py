# Databricks notebook source
# MAGIC %md
# MAGIC # 00 — Configuration
# MAGIC Shared widgets and paths for the Micro-Batch Medallion pipeline.

# COMMAND ----------
dbutils.widgets.text("batch_id", "", "Batch ID")
dbutils.widgets.text("landing_path", "/mnt/landing/telemetry", "Landing")
dbutils.widgets.text("bronze_path", "/mnt/bronze/telemetry/events", "Bronze")
dbutils.widgets.text("silver_path", "/mnt/silver/telemetry/events", "Silver")
dbutils.widgets.text("gold_path", "/mnt/gold/telemetry/device_metrics", "Gold")
batch_id=dbutils.widgets.get("batch_id")
assert batch_id, "batch_id is required"
