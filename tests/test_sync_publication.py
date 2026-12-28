from copy import deepcopy
import hashlib
import json
from pathlib import Path

import httpx
import pytest

from orderflow.pipeline import PREVIEW_LIMIT, encoded
from orderflow.publication_export import FACT_FIELDS, PublicationExportError
from scripts import sync_publication as bridge

TENANT = "11111111-1111-4111-8111-111111111111"
RUN = "22222222-2222-4222-8222-222222222222"
SOURCE = "33333333-3333-4333-8333-333333333333"
END = "2026-11-01T00:00:00Z"


@pytest.fixture
def report():
    manifest = {"source": {"tenant_id": TENANT, "run_id": RUN, "report_owner_source_id": SOURCE,
                           "interval_end": END, "objects": [{"key": "private/source-object"}]}}
    return {"has_success": True, "stale": True, "latest_attempt": {"status": "failed"},
            "last_good": {"run_id": RUN, "source_id": SOURCE, "interval_end": END, "generation": 3,
                          "manifest": manifest, "manifest_sha256": hashlib.sha256(encoded(manifest)).hexdigest(),
                          "summary": {"currency": "USD", "order_count": 1, "order_total_minor": 1200},
                          "order_facts": [{"entity_id": "O1", "entity_version": 1, "total_minor": 1200,
                                           "currency": "USD", "status": "paid", "customer_id": "private-customer"}]}}


def test_source_allowlist_and_complete_snapshot(report):
    value, digest = bridge.select_publication(report, TENANT)
    assert "private" not in bridge.compact(value) and "latest_attempt" not in value
    assert value["order_facts"] == [{k: report["last_good"]["order_facts"][0][k] for k in FACT_FIELDS}]
    assert hashlib.sha256(bridge.compact(value).encode()).hexdigest() == digest
    assert value["generation"] == 3
    with pytest.raises(PublicationExportError, match="different snapshots"):
        bridge.select_publication(report, RUN)
    damaged = deepcopy(report)
    damaged["last_good"]["manifest"]["foreign"] = "modified"
    with pytest.raises(PublicationExportError, match="SHA-256"):
        bridge.select_publication(damaged, TENANT)
    report["last_good"]["summary"]["order_count"] = 2
    with pytest.raises(PublicationExportError, match="partial report"):
        bridge.select_publication(report, TENANT)
    report["last_good"]["summary"]["order_count"] = 1
    report["last_good"]["summary"]["order_total_minor"] = 10
    with pytest.raises(bridge.SyncError, match="total"):
        bridge.select_publication(report, TENANT)


@pytest.mark.parametrize("orders", (0, 60, 101))
def test_a_report_is_synchronized_whole_or_not_at_all(report, orders):
    good = report["last_good"]
    rows = [{**good["order_facts"][0], "entity_id": f"O{n}"} for n in range(orders)]
    good["summary"].update(order_count=orders, order_total_minor=1200 * orders)
    good["order_facts"] = rows[:PREVIEW_LIMIT]
    if orders > PREVIEW_LIMIT:
        with pytest.raises(PublicationExportError, match="100 of 101 order facts.*at most 100 orders"):
            bridge.select_publication(report, TENANT)
    else:
        value, _ = bridge.select_publication(report, TENANT)
        assert [row["entity_id"] for row in value["order_facts"]] == [row["entity_id"] for row in rows]


def test_equivalent_timestamp_encodings_preserve_digest(report):
    expected = bridge.select_publication(report, TENANT)
    report["last_good"]["interval_end"] = END.replace("Z", "+00:00")
    assert bridge.select_publication(report, TENANT) == expected
    report["last_good"]["interval_end"] = "2026-11-01T00:01:00+00:00"
    with pytest.raises(PublicationExportError, match="different snapshots"):
        bridge.select_publication(report, TENANT)


def test_scoped_http_reader_preserves_token_boundary(report, monkeypatch):
    client = httpx.Client
    seen = []
    def respond(request):
        seen.append((request.url.path, request.headers["Authorization"], request.headers["X-Tenant-ID"]))
        return httpx.Response(200, json=report)
    monkeypatch.setattr(bridge.httpx, "Client", lambda **kw: client(transport=httpx.MockTransport(respond), **kw))
    monkeypatch.delenv("ODF_DATABRICKS_EXPORT_TOKEN", raising=False)
    monkeypatch.setenv("ODF_ACCESS_TOKEN", "test-bearer")
    with pytest.raises(bridge.SyncError, match="HTTPS"):
        bridge.read_http_publication("http://example.com", TENANT)
    assert not seen
    assert bridge.read_http_publication("https://example.com", TENANT) == bridge.select_publication(report, TENANT)
    assert seen == [("/v1/reports/latest", "Bearer test-bearer", TENANT)]


def test_integration_credential_is_bound_to_configured_tenant(report, monkeypatch):
    client = httpx.Client
    payload, digest = bridge.select_publication(report, TENANT)
    def respond(request):
        assert request.url.path == "/v1/integrations/databricks/publication"
        assert request.headers["Authorization"] == "Bearer export-token"
        assert "X-Tenant-ID" not in request.headers
        return httpx.Response(200, json={"publication": payload})
    monkeypatch.setattr(bridge.httpx, "Client", lambda **kw: client(transport=httpx.MockTransport(respond), **kw))
    monkeypatch.setenv("ODF_DATABRICKS_EXPORT_TOKEN", "export-token")
    assert bridge.read_http_publication("https://example.com", TENANT) == (payload, digest)
    with pytest.raises(bridge.SyncError, match="different tenant"):
        bridge.read_http_publication("https://example.com", RUN)


@pytest.mark.parametrize("bad_receipt", (False, True))
def test_same_job_and_delta_receipt(report, bad_receipt):
    payload, digest = bridge.select_publication(report, TENANT)
    commands = []
    paths = []
    def call(group, command, *args):
        assert group == "jobs"
        commands.append(command)
        if command == "get":
            assert args == ("45",)
            return {"settings": {"parameters": [{"name": "publication_id"}],
                                 "tasks": [{"task_key": bridge.TASK, "notebook_task":
                                            {"notebook_path": "/Workspace/Users/reader/databricks/orderflow_job"}}]}}
        if command == "run-now":
            assert args[:2] == ("--no-wait", "--json")
            paths.append(Path(args[2][1:]))
            request = json.loads(paths[0].read_bytes())
            assert request["job_id"] == 45 and request["job_parameters"] == {"publication_id": digest}
            assert "order_facts" not in paths[0].read_text()
            return {"run_id": 998}
        if command == "get-run":
            assert args == ("998",)
            return {"job_id": 45, "state": {"life_cycle_state": "TERMINATED", "result_state": "SUCCESS"},
                    "tasks": [{"task_key": bridge.TASK, "run_id": 1234}]}
        assert command == "get-run-output" and args == ("1234",)
        receipt = {k: v for k, v in payload.items() if k != "order_facts"}
        receipt.update(mode="publication", state="passed", publication_sha256="bad" if bad_receipt else digest)
        return {"notebook_output": {"result": json.dumps(receipt)}}
    if bad_receipt:
        with pytest.raises(bridge.SyncError, match="differs"):
            bridge.submit_and_verify(45, payload, digest, call)
    else:
        result = bridge.submit_and_verify(45, payload, digest, call)
        assert result["databricks_run_id"] == 998 and result["task_run_id"] == 1234
        assert "order_facts" not in result
    assert commands == ["get", "run-now", "get-run", "get-run-output"] and not paths[0].exists()


def test_wrong_job_fails_before_data_submission(report):
    payload, digest = bridge.select_publication(report, TENANT)
    def old_job(*args):
        assert args == ("jobs", "get", "42")
        return {"settings": {"tasks": [{"task_key": bridge.TASK}]}}
    with pytest.raises(bridge.SyncError, match="target job"):
        bridge.submit_and_verify(42, payload, digest, old_job)
