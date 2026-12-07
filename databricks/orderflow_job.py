# Databricks notebook source
# MAGIC %md
# MAGIC # OrderFlow replay
# MAGIC Rebuild order state from synthetic source deliveries. The latest order facts publish after comparison with the PostgreSQL and dbt reference shipped with the bundle.

# COMMAND ----------
import json
from pathlib import Path
import sys

dbutils.widgets.text("files_root", "")
dbutils.widgets.text("catalog", "workspace")
root = Path(dbutils.widgets.get("files_root"))
if not root.is_absolute():
    raise ValueError("Run the deployed orderflow_replay job so that files_root points at the bundle")
if not str(root).startswith("/Workspace/"):
    root = Path("/Workspace") / root.relative_to("/")
sys.path[:0] = [str(root / "databricks"), str(root / "src")]
from lakehouse import run

namespace = dbutils.widgets.get("catalog") + ".orderflow_lakehouse"
result = run(spark, namespace, root / "fixtures")
display(spark.table(f"{namespace}.gold_order_facts").orderBy("tenant_id", "entity_id"))
summary = {key: result[key] for key in
           ("arrivals", "bronze_events", "revision_count", "quarantine_count", "tenant_totals")}
dbutils.notebook.exit(json.dumps(summary))
