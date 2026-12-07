"""Build the synthetic reference with OrderFlow ingestion, its worker and the actual dbt project."""
import json
import os
import tempfile
from importlib.metadata import version
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import text
from sqlalchemy.engine import make_url

from orderflow.auth import authenticate_source
from orderflow.db import primitive, tenant_transaction
from orderflow.pipeline import run_daily
from orderflow.schemas import parse_envelope
from orderflow.service import accept_event
from orderflow.worker import drain
from populate_demo import main as populate_demo

ROOT = Path(__file__).resolve().parents[1]


def build_reference():
    load_dotenv(ROOT / ".env", override=False)
    if os.environ.get("ODF_CI_BOOTSTRAP") != "owned-ephemeral":
        raise RuntimeError("Run this replay in its dedicated synthetic PostgreSQL fixture")
    for key in ("ODF_DATABASE_URL", "ODF_DBT_DATABASE_URL"):
        url = make_url(os.environ[key])
        if url.host not in {"127.0.0.1", "localhost"} or url.database != "orderflow" or url.query:
            raise RuntimeError("Expected the isolated loopback OrderFlow database")
    populate_demo()
    keys = json.loads((ROOT / ".runtime/source-keys.json").read_text())
    metadata = json.loads((ROOT / "fixtures/seed_metadata.json").read_text())
    tenants = [row["tenant_id"] for row in metadata["tenants"]]
    for line in (ROOT / "databricks/late_orders.jsonl").read_text().splitlines():
        row = json.loads(line)
        source = authenticate_source(keys[row["source_id"]], row["source_id"])
        accept_event(source, parse_envelope(json.dumps(row["envelope"]).encode()))
        drain(tenants)

    reference = {"current_orders": [], "revisions": [], "quarantines": [], "tenant_totals": []}
    dbt_counts = {}
    oracle = json.loads((ROOT / "fixtures/batch_oracle.json").read_text())
    # The lakehouse fixture adds O2 v3, then late v2; the reviewed v3 amount is still 5000.
    next(order for order in oracle["tenants"][0]["orders"] if order["entity_id"] == "O2")["entity_version"] = 3
    with tempfile.TemporaryDirectory() as directory:
        oracle_path = Path(directory) / "orders.json"
        oracle_path.write_text(json.dumps(oracle), encoding="utf-8")
        for tenant in tenants:
            source = next(row["source_id"] for row in metadata["sources"] if row["tenant_id"] == tenant)
            report = run_daily(tenant, source, "2026-11-07T00:00:00Z", "2026-11-08T00:00:00Z", oracle_path)
            if not report["has_success"] or report["latest_attempt"]["status"] != "succeeded":
                raise RuntimeError("PostgreSQL daily publication failed")
            good = report["last_good"]
            summary = good["summary"]
            dbt_counts[tenant] = good["manifest"]["dbt_tests_passed"]
            reference["current_orders"].extend({"tenant_id": tenant, **order} for order in good["order_facts"])
            reference["tenant_totals"].append({"tenant_id": tenant, "currency": summary["currency"],
                                              "order_count": summary["order_count"], "total_minor": summary["order_total_minor"]})
            with tenant_transaction(tenant) as conn:
                postgres = conn.execute(text("SELECT current_setting('server_version_num')")).scalar_one()
                revisions = conn.execute(text("""
                    SELECT r.tenant_id, r.entity_type, r.entity_id, r.entity_version, r.source_id,
                           e.source_event_id, r.effective_at, r.payload
                    FROM orderflow.entity_revisions r JOIN orderflow.inbox_events e USING (tenant_id, event_id)
                    WHERE r.tenant_id = :t ORDER BY r.entity_type, r.entity_id, r.entity_version
                """), {"t": tenant}).mappings()
                reference["revisions"].extend(primitive(dict(row)) for row in revisions)
                quarantines = conn.execute(text("""
                    SELECT q.tenant_id, e.source_id, e.source_event_id, q.reason_code
                    FROM orderflow.quarantines q JOIN orderflow.inbox_events e USING (tenant_id, event_id)
                    WHERE q.tenant_id = :t ORDER BY e.source_id, e.source_event_id
                """), {"t": tenant}).mappings()
                reference["quarantines"].extend(primitive(dict(row)) for row in quarantines)
    if not dbt_counts or not all(count > 0 for count in dbt_counts.values()):
        raise RuntimeError("Missing dbt test results")
    return reference, {"postgres": f"{int(postgres) // 10000}.{int(postgres) % 10000}",
                       "dbt": version("dbt-core"), "dbt_tests_by_tenant": dbt_counts}
