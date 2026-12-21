# Databricks notebook source
# MAGIC %md
# MAGIC # Publish the current tenant-bound OrderFlow report

# COMMAND ----------
import json
from pathlib import Path
import sys

# The deployment owner controls import paths and the export destination. The
# runner supplies only the expected publication digest, never rows or URLs.
dbutils.widgets.text("publication_id", "")
publication_id = dbutils.widgets.get("publication_id")
scope = "orderflow-publisher"
root = Path(dbutils.secrets.get(scope, "files-root"))
if not root.is_absolute() or not root.is_relative_to("/Workspace") or ".." in root.parts:
    raise ValueError("Configure an absolute workspace bundle root")
sys.path[:0] = [str(root / "databricks"), str(root / "src")]
from publication import fetch_publication, publish

publication_json = fetch_publication(
    publication_id, dbutils.secrets.get(scope, "origin"),
    dbutils.secrets.get(scope, "tenant"), dbutils.secrets.get(scope, "export-token"),
)
namespace = dbutils.secrets.get(scope, "catalog") + ".orderflow_lakehouse"
summary = publish(spark, namespace, publication_json)
dbutils.notebook.exit(json.dumps(summary))
