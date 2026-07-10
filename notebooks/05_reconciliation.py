# Databricks notebook source
# MAGIC %md
# MAGIC # 05 — Reconciliation and Data Quality
# COMMAND ----------
# MAGIC %run ./00_config
# COMMAND ----------
bronze_count=spark.read.format("delta").load(bronze_path).filter(f"_batch_id='{batch_id}'").count()
silver_count=spark.read.format("delta").load(silver_path).filter(f"_batch_id='{batch_id}'").count()
assert silver_count <= bronze_count, f"Invalid counts bronze={bronze_count}, silver={silver_count}"
print({"batch_id":batch_id,"bronze_rows":bronze_count,"silver_rows":silver_count,"status":"PASSED"})
