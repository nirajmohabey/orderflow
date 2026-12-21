"""Check a release against a trusted publisher digest without running bundle code."""
import argparse
import ast
import hashlib
from io import BytesIO
import json
from pathlib import Path
import stat
from zipfile import ZipFile

from jsonschema.validators import validator_for
import yaml

FIXTURES = ["happy_path", "duplicates", "late_versions", "equal_effective_times",
            "conflicting_versions", "invalid_payloads", "tenant_isolation"]
FILES = {
    "LICENSE", "databricks.yml", "databricks/README.md", "databricks/orderflow_job.py",
    "databricks/fixture_job.py", "databricks/lakehouse.py", "databricks/publication.py",
    "databricks/reference.json", "databricks/late_orders.jsonl", "fixtures/expected_state.json",
    "fixtures/seed_metadata.json", "src/orderflow/__init__.py", "src/orderflow/schemas.py",
    *(f"fixtures/{name}.jsonl" for name in FIXTURES),
}


def _bundle_patterns(node: dict) -> dict:
    # The CLI uses Unicode properties that Python's re cannot compile.
    # This bundle only uses ASCII reference names, a strict subset.
    pattern = node.get("pattern")
    if isinstance(pattern, str):
        node["pattern"] = pattern.replace(r"[\p{L}\p{N}]", "[A-Za-z0-9]").replace(r"\p{L}", "[A-Za-z]")
    return node


def verify(package: Path, schema_file: Path, expected_sha256: str):
    with package.open("rb") as source:
        raw = source.read(8 * 1024**2 + 1)
    if len(raw) > 8 * 1024**2 or hashlib.sha256(raw).hexdigest() != expected_sha256:
        raise ValueError("Bundle digest or size mismatch")
    with ZipFile(BytesIO(raw)) as archive:
        entries = archive.infolist()
        if len(entries) != len(FILES) or set(archive.namelist()) != FILES:
            raise ValueError("Unexpected, missing or duplicate archive member")
        if any(not stat.S_ISREG(item.external_attr >> 16) or item.file_size > 1024**2 for item in entries):
            raise ValueError("Expected only bounded regular files")
        files = {item.filename: archive.read(item) for item in entries}
    config = yaml.safe_load(files["databricks.yml"])
    schema = json.loads(schema_file.read_bytes(), object_hook=_bundle_patterns)
    validator_for(schema)(schema).validate(config)
    jobs = config["resources"]["jobs"]
    for key, name in (("orderflow_replay", "orderflow_job"), ("orderflow_fixture", "fixture_job")):
        job = jobs[key]
        task, = job["tasks"]
        if task["notebook_task"]["notebook_path"] != f"./databricks/{name}.py":
            raise ValueError("Unexpected notebook path")
        if not files[f"databricks/{name}.py"].startswith(b"# Databricks notebook source"):
            raise ValueError("Job entry point must be a Databricks source notebook")
        if (task.get("environment_key") != "serverless" or job.get("schedule") or job.get("trigger")
                or job["max_concurrent_runs"] != 1):
            raise ValueError("Expected on-demand, single-writer serverless jobs")
    if jobs["orderflow_replay"]["parameters"] != [{"name": "publication_id", "default": ""}]:
        raise ValueError("Expected a digest-only publication job")
    functions = ast.parse(files["databricks/publication.py"]).body
    if not {"publish", "fetch_publication"} <= {node.name for node in functions if isinstance(node, ast.FunctionDef)}:
        raise ValueError("Missing publication entry point")
    if json.loads(files["fixtures/expected_state.json"])["sequence"] != [name + ".jsonl" for name in FIXTURES]:
        raise ValueError("Unexpected fixture sequence")
    rows = [json.loads(line) for name, data in files.items() if name.endswith(".jsonl") for line in data.splitlines()]
    tenants = json.loads(files["fixtures/seed_metadata.json"])["tenants"]
    reference = json.loads(files["databricks/reference.json"])
    if len(rows) != 16 or len(tenants) != 2 or len(reference["revisions"]) != 11:
        raise ValueError("Released fixtures differ from the verified replay")
    if set(config["sync"]["paths"]) != {"databricks", "fixtures", "src/orderflow"}:
        raise ValueError("Unexpected sync directories")
    print(f"Checked the schema and {len(rows)} arrivals from {len(files)} packaged files.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("package", type=Path)
    parser.add_argument("schema", type=Path)
    parser.add_argument("--sha256", required=True, help="SHA-256 from a trusted release channel")
    args = parser.parse_args()
    verify(args.package, args.schema, args.sha256)
