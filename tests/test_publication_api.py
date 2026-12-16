"""HTTP authentication and tenant scope for the machine-readable publication."""
import pytest
from fastapi.testclient import TestClient

from orderflow import pipeline
from orderflow.api import app
from test_sync_publication import TENANT, report


PATH = "/v1/integrations/databricks/publication"
TOKEN = "test-export-credential-" + "x" * 32
AUTH = {"Authorization": "Bearer " + TOKEN}


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setenv("ODF_DATABASE_URL", "postgresql+psycopg://unused@localhost/test")
    monkeypatch.setenv("ODF_AUTH_SECRET", "a" * 40)
    monkeypatch.setenv("ODF_APP_ENV", "test")
    monkeypatch.setenv("ODF_DEMO_MODE", "false")
    monkeypatch.setenv("ODF_ALLOWED_HOSTS", "testserver")
    monkeypatch.setenv("ODF_WORKER_TENANTS", TENANT)
    monkeypatch.setenv("ODF_DATABRICKS_EXPORT_TENANT", TENANT)
    monkeypatch.setenv("ODF_DATABRICKS_EXPORT_TOKEN", TOKEN)
    with TestClient(app, base_url="https://testserver", follow_redirects=False) as connection:
        yield connection


def test_only_demo_pages_allow_the_metrics_frame(client):
    frame = "frame-src https://portfolio-niraj-mohabeys-projects.vercel.app/demo-metrics.html"
    for path in ("/", "/lakehouse", "/lakehouse/publication.json", "/lakehouse/acceptance.json", PATH):
        policy = client.get(path).headers["content-security-policy"].split("; ")
        frames = [directive for directive in policy if directive.startswith("frame-src ")]
        assert frames == ([frame] if path in {"/", "/lakehouse"} else [])
        assert "script-src 'self'" in policy


def test_only_configured_tenant_and_projected_data_are_exported(client, monkeypatch, report):
    tenants = []
    monkeypatch.setattr(pipeline, "read_latest_report", lambda tenant: tenants.append(tenant) or report)
    for path in (PATH, PATH + "/"):
        response = client.get(path, headers=AUTH)
        assert response.status_code == 200 and response.headers["cache-control"] == "no-store"
        assert response.json()["publication"]["tenant_id"] == TENANT
        assert "private" not in response.text and "latest_attempt" not in response.text
    assert tenants == [TENANT, TENANT]


def test_invalid_credentials_and_tenant_overrides_never_touch_storage(client, monkeypatch):
    monkeypatch.setattr(pipeline, "read_latest_report", lambda _: pytest.fail("Unexpected database read"))
    for headers in ({}, {"Authorization": "Bearer invalid"}, {"Authorization": "Basic " + TOKEN},
                    [("Authorization", "Bearer " + TOKEN), ("Authorization", "Bearer invalid")]):
        assert client.get(PATH, headers=headers).status_code == 401
    assert client.get(PATH + "?tenant_id=other", headers=AUTH).status_code == 400
    assert client.get(PATH, headers={**AUTH, "X-Tenant-ID": "other"}).status_code == 400
    monkeypatch.delenv("ODF_DATABRICKS_EXPORT_TOKEN")
    assert client.get(PATH, headers=AUTH).status_code == 401
    monkeypatch.setenv("ODF_DATABRICKS_EXPORT_TOKEN", TOKEN)
    monkeypatch.setenv("ODF_DATABRICKS_EXPORT_TENANT", "22222222-2222-4222-8222-222222222222")
    assert client.get(PATH, headers=AUTH).status_code == 401


def test_no_success_returns_a_generic_uncached_conflict(client, monkeypatch):
    monkeypatch.setattr(pipeline, "read_latest_report", lambda _: {"has_success": False})
    response = client.get(PATH, headers=AUTH)
    assert response.status_code == 409
    assert response.json()["code"] == "publication_unavailable"
    assert response.headers["cache-control"] == "no-store"
