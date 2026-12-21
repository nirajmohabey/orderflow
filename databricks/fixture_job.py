# Databricks notebook source
# MAGIC %md
# MAGIC # Replay synthetic fixtures in a separate schema

# COMMAND ----------
import json
from pathlib import Path
import sys

root = Path(dbutils.secrets.get("orderflow-fixture", "files-root"))
if not root.is_absolute() or not root.is_relative_to("/Workspace") or ".." in root.parts:
    raise ValueError("Configure an absolute workspace bundle root")
sys.path[:0] = [str(root / "databricks"), str(root / "src")]
from lakehouse import run

namespace = dbutils.secrets.get("orderflow-fixture", "catalog") + ".orderflow_fixture"
result = run(spark, namespace, root / "fixtures")
display(spark.table(f"{namespace}.gold_order_facts").orderBy("tenant_id", "entity_id"))
summary = {key: result[key] for key in
           ("arrivals", "bronze_events", "revision_count", "quarantine_count", "tenant_totals")}
dbutils.notebook.exit(json.dumps(summary))
