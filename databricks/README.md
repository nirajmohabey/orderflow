# OrderFlow on Databricks

The existing OrderFlow pipeline sends a tenant’s last successfully published PostgreSQL and dbt report to a Databricks job. The job reconciles order count, total and currency, then saves the complete order snapshot with its source, run ID and PostgreSQL manifest hash in managed Delta storage. [Public project](https://orderflow-hazel.vercel.app/lakehouse)

## Run in Databricks Free Edition

Choose a personal Free Edition workspace. It includes quota-limited serverless compute and default storage with no card or trial. OrderFlow separates on-demand publication from fixture replay. Use a workspace that supports distinct identities and secret scopes for the two jobs. Viewing the public report never starts a job. [Free Edition signup](https://docs.databricks.com/aws/en/getting-started/free-edition) · [Quotas](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)

Clone the [OrderFlow repository](https://github.com/nirajmohabey/orderflow) and install its Python dependencies. Open a shell in the directory containing `databricks.yml`. With the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) installed, substitute your Free Edition workspace URL for the example host and sign in through the browser.

Set the bundle variables BUNDLE_VAR_publisher, BUNDLE_VAR_fixture_runner and BUNDLE_VAR_operator to workspace usernames. Use separate run identities with write access only to their respective schemas. Restrict bundle file writes to the deployment owner. Grant read access on the orderflow-publisher secret scope only to the publication identity. Store the absolute /Workspace bundle files path in files-root, the destination catalog in catalog, the HTTPS OrderFlow origin in origin, the tenant UUID in tenant, and the tenant-bound export token in export-token. Give the fixture identity its own orderflow-fixture scope containing only files-root and catalog. Workspaces without these controls should use the local replay.

```sh
databricks auth login --host https://YOUR-WORKSPACE.cloud.databricks.com --profile orderflow-free
databricks bundle validate -t free -p orderflow-free
databricks bundle deploy -t free -p orderflow-free
databricks bundle sync --full -t free -p orderflow-free
databricks bundle summary -t free -p orderflow-free
```

The full sync uploads the current notebook even when extracted release files keep their original archive timestamps.

The configured destination catalog must already exist. The job needs permission to create the `orderflow_lakehouse` schema, tables and views. Use the job ID from the bundle summary and a tenant with a published report. With OrderFlow’s database connection configured, run the following command from the repository’s Python environment.

```sh
python scripts/pipeline.py sync-databricks --tenant TENANT_UUID --job-id JOB_ID --profile orderflow-free
```

For the hosted application, set a high-entropy `ODF_DATABRICKS_EXPORT_TOKEN` and its bound `ODF_DATABRICKS_EXPORT_TENANT` on the OrderFlow server. That tenant must be one of its configured worker tenants. Supply the same export token through the operator’s local environment and use the existing hosted application as the source:

```sh
python scripts/pipeline.py sync-databricks --orderflow-url https://orderflow-hazel.vercel.app --tenant TENANT_UUID --job-id JOB_ID --profile orderflow-free
```

The application checks the original manifest and returns only order facts and publication metadata. The operator command starts the job and checks its Delta readback against that snapshot. A viewer can use their own `ODF_ACCESS_TOKEN` with the same command when the export token is unset. Job parameters contain only the expected publication digest. The job independently retrieves the current publication from its configured tenant-bound endpoint and checks that digest before writing. Local reports must match the hosted projection. Scheduled sync is disabled.

| Table or view | Contents |
|---|---|
| `report_publications` | Immutable snapshots by tenant and OrderFlow run, including zero-order reports |
| `latest_report_publications` | The current snapshot for each tenant, ordered by report interval end and PostgreSQL generation |
| `published_order_facts` | Current order rows, including source run and manifest hash |

## Run the regression replay

Use the separate fixture job for regression runs. Order O2 arrives at version 3 with a value of $50, then at version 2 with a value of $45. Both revisions are retained. Only the $50 version contributes to the latest order value. [Replay evidence](https://orderflow-hazel.vercel.app/lakehouse/acceptance.json)

```sh
databricks bundle run -t free -p orderflow-free orderflow_fixture
```

| Table | What one row represents |
|---|---|
| `bronze_events` | One input delivery, including repeated source events, in fixture order |
| `silver_decisions` | The disposition of one distinct source event with its tenant, revision and quarantine reason |
| `gold_order_facts` | The latest accepted version of one order in one tenant after reconciliation |

Compare the two current orders in the notebook output. Retailer one has O1 at $30 and O2 at $50. Retailer two has a product and no orders. To inspect versions or quarantines, query the tables in the sample schema.

```sql
SELECT sequence, entity_version, outcome
FROM workspace.orderflow_fixture.silver_decisions
WHERE tenant_id = '11111111-1111-4111-8111-111111111111'
  AND entity_type = 'order' AND entity_id = 'O2'
ORDER BY sequence;

SELECT reason_code, count(*) AS events
FROM workspace.orderflow_fixture.silver_decisions
WHERE outcome = 'quarantined'
GROUP BY reason_code;
```

## Size limit

A sync sends a whole report or nothing. OrderFlow keeps up to 100 order rows in the published report, so a report with 101 or more orders is refused with the row counts in the message. The job input is also limited to 8 KiB, which long order IDs can reach before 100 rows. Sending larger reports would need a different transfer method, such as a file upload.

## How publication is checked

The [recorded Free Edition runs](https://github.com/nirajmohabey/orderflow/blob/lakehouse-v1/artifacts/lakehouse/free-edition.json) include the JSON returned by the serverless notebook and the three managed Delta table names confirmed through Unity Catalog. The public report can be opened when the workspace is idle.

The local and managed job use the same `lakehouse.py` code. A fixed-order batch of at most 1,000 synthetic arrivals keeps each replay inspectable. The job compares current orders, accepted revisions, quarantine reasons and per-tenant totals against `reference.json` before replacing the gold table in a single Delta transaction. The checked-in reference is produced using OrderFlow’s PostgreSQL worker and dbt tests. CI rebuilds that reference, interrupts the pipeline after bronze, resumes it, runs it again, and challenges the publication gate.

The [GitHub repository](https://github.com/nirajmohabey/orderflow) contains the Docker and GitHub Actions setup for running the full cross-engine verification. The smaller downloadable project contains everything the Free Edition notebook needs.

From the full repository, run the following commands to reproduce the evidence. The Compose project creates an isolated PostgreSQL fixture in memory. Docker builds the Spark image once and the replay processes the bundled files locally.

```sh
python scripts/docker_env.py
docker compose --env-file .env.docker -f compose.lakehouse.yml up --build --abort-on-container-exit --exit-code-from acceptance
docker compose --env-file .env.docker -f compose.lakehouse.yml cp acceptance:/tmp/orderflow-evidence/acceptance.json ./lakehouse-acceptance.json
docker compose --env-file .env.docker -f compose.lakehouse.yml down
```

In the evidence JSON, `arrivals` counts all 16 bronze deliveries. The `bronze_events` metric counts 13 distinct source identities after deduplication.
