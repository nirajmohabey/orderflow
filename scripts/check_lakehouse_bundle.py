"""Verify the release ZIP independently of the source checkout or a workspace login."""
import argparse
import json
from pathlib import Path
import sys
import tempfile
from zipfile import ZipFile

from jsonschema.validators import validator_for
import yaml


def verify(package: Path, schema_file: Path):
    with tempfile.TemporaryDirectory() as directory, ZipFile(package) as archive:
        root = Path(directory)
        for entry in archive.infolist():
            destination = (root / entry.filename).resolve()
            if not destination.is_relative_to(root):
                raise ValueError(f"Invalid archive entry: {entry.filename}")
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(archive.read(entry))
        config = yaml.safe_load((root / "databricks.yml").read_text(encoding="utf-8"))
        schema = json.loads(schema_file.read_text(encoding="utf-8"))
        validator_for(schema)(schema).validate(config)
        job = config["resources"]["jobs"]["orderflow_replay"]
        task, = job["tasks"]
        notebook = root / task["notebook_task"]["notebook_path"]
        if not notebook.read_text(encoding="utf-8").startswith("# Databricks notebook source"):
            raise ValueError("Job entry point must be a Databricks source notebook")
        if task.get("environment_key") != "serverless" or job.get("schedule") or job.get("trigger"):
            raise ValueError("The Free Edition replay must be on-demand and serverless")
        parameters = {parameter["name"]: parameter["default"] for parameter in job["parameters"]}
        if parameters != {"mode": "publication", "publication_json": ""} or job["max_concurrent_runs"] != 1:
            raise ValueError("Expected the on-demand, single-writer OrderFlow publication job")
        sys.path[:0] = [str(root / "databricks"), str(root / "src")]
        from publication import publish
        from lakehouse import _input
        if not callable(publish):
            raise ValueError("Missing the publication entry point")
        rows, tenants = _input(root / "fixtures")
        reference = json.loads((root / "databricks/reference.json").read_text(encoding="utf-8"))
        if len(rows) != 16 or len(tenants) != 2 or len(reference["revisions"]) != 11:
            raise ValueError("Released fixtures differ from the verified replay")
        if not all((root / directory).is_dir() for directory in config["sync"]["paths"]):
            raise ValueError("The bundle references a missing sync directory")
        print(f"Validated the Databricks schema and loaded {len(rows)} arrivals from {len(archive.namelist())} packaged files.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("package", type=Path)
    parser.add_argument("schema", type=Path)
    args = parser.parse_args()
    verify(args.package, args.schema)
