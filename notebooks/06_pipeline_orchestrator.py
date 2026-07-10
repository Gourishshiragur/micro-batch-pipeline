# Databricks notebook source
# MAGIC %md
# MAGIC # 06 — End-to-End Orchestrator
# MAGIC Runs Bronze → Silver → Gold → Reconciliation in dependency order.
# COMMAND ----------
dbutils.widgets.text("batch_id","","Batch ID")
batch_id=dbutils.widgets.get("batch_id")
assert batch_id
args={"batch_id":batch_id}
for notebook in ["02_bronze_ingestion","03_silver_processing","04_gold_aggregation","05_reconciliation"]:
    print(f"Running {notebook}")
    dbutils.notebook.run(notebook,3600,args)
print(f"PIPELINE SUCCESS batch={batch_id}")
