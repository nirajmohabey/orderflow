"""Package the OrderFlow Databricks job and its optional fixture replay."""
import argparse
import hashlib
import json
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

ROOT = Path(__file__).resolve().parents[1]


def build(output: Path):
    sequence = json.loads((ROOT / "fixtures/expected_state.json").read_text(encoding="utf-8"))["sequence"]
    files = [
        "LICENSE", "databricks.yml", "databricks/README.md", "databricks/orderflow_job.py", "databricks/fixture_job.py",
        "databricks/lakehouse.py", "databricks/publication.py", "databricks/reference.json", "databricks/late_orders.jsonl",
        "fixtures/expected_state.json", "fixtures/seed_metadata.json",
        "src/orderflow/__init__.py", "src/orderflow/schemas.py",
        *(f"fixtures/{name}" for name in sequence),
    ]
    output.parent.mkdir(parents=True, exist_ok=True)
    with ZipFile(output, "w") as archive:
        for name in sorted(files):
            path = (ROOT / name).resolve()
            if not path.is_relative_to(ROOT) or ".." in Path(name).parts:
                raise ValueError(f"Invalid project path {name!r}")
            info = ZipInfo(name, date_time=(2026, 1, 1, 0, 0, 0))
            info.compress_type = ZIP_DEFLATED
            info.create_system = 3
            info.external_attr = 0o100644 << 16
            archive.writestr(info, path.read_bytes())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    package = parser.parse_args().output
    build(package)
    print(hashlib.sha256(package.read_bytes()).hexdigest())
