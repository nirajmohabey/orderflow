# Databricks notebook source
# MAGIC %md
# MAGIC # OrderFlow publications
# MAGIC Publish a checked OrderFlow report to Delta. Explicit fixture mode runs the regression replay.

# COMMAND ----------
import json
from pathlib import Path
import sys

dbutils.widgets.text("files_root", "")
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("mode", "publication")
dbutils.widgets.text("publication_json", "")
root = Path(dbutils.widgets.get("files_root"))
if not root.is_absolute():
    raise ValueError("Run the deployed orderflow_replay job so that files_root points at the bundle")
if not str(root).startswith("/Workspace/"):
    root = Path("/Workspace") / root.relative_to("/")
sys.path[:0] = [str(root / "databricks"), str(root / "src")]
namespace = dbutils.widgets.get("catalog") + ".orderflow_lakehouse"
mode = dbutils.widgets.get("mode")
publication_json = dbutils.widgets.get("publication_json")
if mode == "publication" and publication_json:
    from publication import publish
    summary = publish(spark, namespace, publication_json)
elif mode == "fixture" and not publication_json:
    from lakehouse import run
    result = run(spark, namespace, root / "fixtures")
    display(spark.table(f"{namespace}.gold_order_facts").orderBy("tenant_id", "entity_id"))
    summary = {key: result[key] for key in
               ("arrivals", "bronze_events", "revision_count", "quarantine_count", "tenant_totals")}
else:
    raise ValueError("Supply publication_json for publication mode, or select fixture mode with no publication")
dbutils.notebook.exit(json.dumps(summary))
