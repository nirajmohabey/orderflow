"""Exercise local and hosted storage boundaries with small fixtures."""
import hashlib
import json
import os
from pathlib import Path
import re
import stat

import pytest
from jsonschema.exceptions import ValidationError

from orderflow import service
from orderflow.objects import LocalObjectStore
from orderflow.private_files import private_dir, protect, write_private
from scripts.check_lakehouse_bundle import verify
from scripts.package_lakehouse import build

ROOT = Path(__file__).resolve().parents[1]


def test_private_state_is_exclusive(tmp_path):
    root = private_dir(tmp_path / "private")
    config = root / "state"
    write_private(config, "fixture")
    with pytest.raises(FileExistsError):
        write_private(config, "replacement")
    assert protect(config).read_bytes() == b"fixture"
    if os.name != "nt":
        assert stat.S_IMODE(root.stat().st_mode) == 0o700
        config.chmod(0o644)
        assert stat.S_IMODE(protect(config).stat().st_mode) == 0o600
        link = root / "redirect"
        link.symlink_to(config)
        with pytest.raises(PermissionError):
            protect(link)


def test_local_objects_remain_immutable_and_private(tmp_path):
    store = LocalObjectStore(tmp_path / "objects")
    item = store.put_immutable("items/a", b"one")
    assert store.put_immutable("items/a", b"one") == item
    assert store.get("items/a") == b"one"
    if os.name != "nt":
        assert stat.S_IMODE((store.root / "items/a").stat().st_mode) == 0o600


@pytest.mark.parametrize("field,value", [
    ("source_events", 50000), ("events", 100000), ("pending", 10000),
    ("source_pending", 5000), ("bytes", 256 * 1024**2), ("source_bytes", 128 * 1024**2),
    ("unauthorised", 100), ("total", 50000), ("owned", 25000),
])
def test_event_capacity_uses_cumulative_counts(monkeypatch, field, value):
    usage = dict.fromkeys(("events", "source_events", "pending", "source_pending",
                           "bytes", "source_bytes", "unauthorised", "total", "owned", "known"), 0)
    usage[field] = value
    monkeypatch.setattr(service, "_one", lambda _, query, params: None if "SELECT 1 FROM orderflow.source_authorities" in query and "count(*)" not in query else usage)
    with pytest.raises(service.DomainError) as error:
        service._check_event_budget(None, {"payload": "{}"})
    assert error.value.status == 429


def test_release_verification_requires_a_trusted_digest(tmp_path):
    package = tmp_path / "release.zip"
    schema = tmp_path / "schema.json"
    def variable_pattern(prefix):
        pattern = rf"\$\{{{prefix}\.\p{{L}}+([-_]*[\p{{L}}\p{{N}}]+)*\}}"
        node = {"pattern": pattern}
        for key in ("user_name", "run_as", "orderflow_fixture", "jobs", "resources"):
            node = {"properties": {key: node}}
        schema.write_text(json.dumps(node), encoding="utf-8")

    variable_pattern("var")
    build(package)
    digest = hashlib.sha256(package.read_bytes()).hexdigest()
    verify(package, schema, digest)
    with pytest.raises(ValueError, match="digest"):
        verify(package, schema, "0" * 64)
    variable_pattern("workspace")
    with pytest.raises(ValidationError):
        verify(package, schema, digest)


def test_container_and_bootstrap_inputs_are_pinned():
    for name in ("Dockerfile", "Dockerfile.batch", "Dockerfile.lakehouse", "infra/Dockerfile.postgres"):
        for line in (ROOT / name).read_text(encoding="utf-8").splitlines():
            if line.startswith(("FROM ", "# syntax=")):
                assert re.search(r"@sha256:[0-9a-f]{64}(?: |$)", line)
    for name in ("acceptance", "benchmark-v2"):
        for line in (ROOT / f".github/workflows/{name}.yml").read_text(encoding="utf-8").splitlines():
            if "postgres:17.12" in line:
                assert re.search(r"postgres:17\.12@sha256:[0-9a-f]{64}(?: |$)", line)
            if "pip install " in line:
                assert "--require-hashes" in line
