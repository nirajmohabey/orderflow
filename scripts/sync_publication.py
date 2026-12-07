"""Send a tenant's published OrderFlow facts to its deployed Databricks job."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from time import monotonic, sleep
from urllib.parse import urlsplit
from uuid import UUID, uuid4

import httpx

from orderflow.pipeline import read_latest_report
from orderflow.publication_export import PublicationExportError, project_publication

ROOT = Path(__file__).resolve().parents[1]

TASK = "reconcile_and_publish"


class SyncError(RuntimeError):
    """Messages are printable and contain no source records or credentials."""


def compact(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=True, separators=(",", ":"), allow_nan=False)


def read_http_publication(origin, tenant_id):
    parts = urlsplit(origin)
    local = parts.scheme == "http" and parts.hostname in {"localhost", "127.0.0.1", "::1"}
    if (not parts.hostname or parts.username is not None or parts.password is not None
            or parts.query or parts.fragment or parts.path not in {"", "/"}
            or (not local and parts.scheme != "https")):
        raise SyncError("Use an HTTPS OrderFlow origin (loopback HTTP is supported for local development)")
    export_token = os.environ.get("ODF_DATABRICKS_EXPORT_TOKEN")
    token = export_token or os.environ.get("ODF_ACCESS_TOKEN")
    if not token:
        raise SyncError("Set ODF_DATABRICKS_EXPORT_TOKEN or a viewer's ODF_ACCESS_TOKEN for this tenant")
    path = "/v1/integrations/databricks/publication" if export_token else "/v1/reports/latest"
    headers = {"Authorization": "Bearer " + token}
    if not export_token:
        headers["X-Tenant-ID"] = tenant_id
    with httpx.Client(timeout=30, follow_redirects=False) as client:
        response = client.get(origin.rstrip("/") + path, headers=headers)
    if response.status_code != 200:
        raise SyncError(f"OrderFlow report request returned HTTP {response.status_code}")
    body = response.json()
    if export_token:
        return verify_projection(body["publication"], tenant_id)
    return select_publication(body, tenant_id)


def select_publication(report, tenant_id):
    return verify_projection(project_publication(report, tenant_id), tenant_id)


def verify_projection(value, tenant_id):
    sys.path.insert(0, str(ROOT / "databricks"))
    from publication import check_publication

    if value.get("tenant_id") != tenant_id:
        raise SyncError("OrderFlow returned a publication for a different tenant")
    try:
        return check_publication(compact(value))
    except ValueError:
        raise SyncError("OrderFlow publication failed row, total, currency, or input size validation") from None


def cli_call(executable, profile, *args):
    # The CLI authenticates independently. OrderFlow environment credentials stay in this process.
    env = {key: value for key, value in os.environ.items() if not key.upper().startswith("ODF_")}
    result = subprocess.run([executable, *args, "--profile", profile, "--output", "json"],
                            stdin=subprocess.DEVNULL, capture_output=True, timeout=90, env=env)
    if result.returncode:
        raise SyncError(f"Databricks {' '.join(args[:2])} failed (exit {result.returncode})")
    return json.loads(result.stdout)


def submit_and_verify(job_id, payload, digest, call):
    # Preflight prevents accidentally submitting tenant data to an unrelated or outdated notebook.
    settings = call("jobs", "get", str(job_id))["settings"]
    tasks = settings.get("tasks", [])
    parameters = {param["name"] for param in settings.get("parameters", [])}
    if (len(tasks) != 1 or tasks[0]["task_key"] != TASK
            or Path(tasks[0].get("notebook_task", {}).get("notebook_path", "")).stem != "orderflow_job"
            or not {"mode", "publication_json"} <= parameters):
        raise SyncError("The target job does not match the deployed OrderFlow publication notebook")
    request = compact({"job_id": job_id, "idempotency_token": str(uuid4()),
                       "job_parameters": {"mode": "publication", "publication_json": compact(payload)}})
    if len(request.encode("ascii")) > 8192:
        raise SyncError("The complete Databricks run request exceeds the 8 KiB sync limit")
    with tempfile.TemporaryDirectory(prefix="orderflow-publish-") as folder:
        path = Path(folder) / "request.json"
        path.write_text(request, encoding="ascii")
        started = call("jobs", "run-now", "--no-wait", "--json", "@" + str(path))
    run_id = int(started["run_id"])
    print(f"Submitted OrderFlow to Databricks job {job_id}, run {run_id}", file=sys.stderr, flush=True)
    deadline = monotonic() + 25 * 60
    while monotonic() < deadline:
        run = call("jobs", "get-run", str(run_id))
        state = run["state"]
        if state["life_cycle_state"] in {"TERMINATED", "SKIPPED", "INTERNAL_ERROR", "BLOCKED"}:
            break
        sleep(8)
    else:
        raise SyncError(f"Timed out waiting for Databricks run {run_id}")
    if (int(run["job_id"]) != job_id or state.get("result_state") != "SUCCESS"
            or len(run["tasks"]) != 1 or run["tasks"][0]["task_key"] != TASK):
        raise SyncError(f"Databricks run {run_id} did not complete the OrderFlow task successfully")
    task_run_id = int(run["tasks"][0]["run_id"])
    output = call("jobs", "get-run-output", str(task_run_id)).get("notebook_output", {})
    if output.get("truncated") or not output.get("result"):
        raise SyncError(f"Databricks run {run_id} has no complete publication receipt")
    observed = json.loads(output["result"])
    expected = {key: value for key, value in payload.items() if key != "order_facts"}
    expected.update(state="passed", mode="publication", publication_sha256=digest)
    if compact({key: observed.get(key) for key in expected}) != compact(expected):
        raise SyncError(f"Databricks receipt for run {run_id} differs from the OrderFlow publication")
    return {**expected, "job_id": job_id, "databricks_run_id": run_id, "task_run_id": task_run_id}


def add_arguments(parser):
    parser.add_argument("--tenant", required=True, type=UUID, help="OrderFlow tenant UUID")
    parser.add_argument("--job-id", required=True, type=int, help="Deployed OrderFlow Databricks job ID")
    parser.add_argument("--profile", required=True, help="Databricks Free Edition CLI profile")
    parser.add_argument("--databricks-cli", default="databricks", help="Path to the official CLI executable")
    parser.add_argument("--orderflow-url", help="Read the tenant-bound integration endpoint with "
                        "ODF_DATABRICKS_EXPORT_TOKEN, or /v1/reports/latest with a viewer's ODF_ACCESS_TOKEN. "
                        "Omit to use the configured OrderFlow database reader.")


def run_command(args):
    try:
        tenant_id = str(args.tenant)
        if args.orderflow_url:
            payload, digest = read_http_publication(args.orderflow_url, tenant_id)
        else:
            payload, digest = select_publication(read_latest_report(tenant_id), tenant_id)
        def call(*command):
            return cli_call(args.databricks_cli, args.profile, *command)
        receipt = submit_and_verify(args.job_id, payload, digest, call)
    except Exception as error:
        # Library errors may embed record bodies, connection URLs or other credentials.
        print(str(error) if isinstance(error, (PublicationExportError, SyncError)) else type(error).__name__, file=sys.stderr)
        return 2
    print(compact(receipt))
    return 0
