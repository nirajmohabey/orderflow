# OrderFlow lakehouse replay

OrderFlow replays synthetic product and order events from two retailers into Delta tables. Order O2 arrives at version 3 with a value of $50, then at version 2 with a value of $45. Both revisions are retained. Only the $50 version contributes to the latest order value. [Public replay report](https://orderflow-hazel.vercel.app/lakehouse) · [Machine-readable results](https://orderflow-hazel.vercel.app/lakehouse/acceptance.json)

## Run in Databricks Free Edition

Choose a personal Free Edition workspace. It includes quota-limited serverless compute and default storage with no card or trial. The demo uses synthetic fixtures, a single on-demand task and Unity Catalog managed Delta tables. Viewing the public report never starts a job. [Free Edition signup](https://docs.databricks.com/aws/en/getting-started/free-edition) · [Quotas](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)

Download and extract the [Databricks project](https://github.com/nirajmohabey/orderflow/releases/download/lakehouse-v1/OrderFlow-Databricks.zip), or clone the repository. Open a shell in the directory containing `databricks.yml`. With the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) installed, substitute your Free Edition workspace URL for the example host and sign in through the browser.

```sh
databricks auth login --host https://YOUR-WORKSPACE.cloud.databricks.com --profile orderflow-free
databricks bundle validate -t free -p orderflow-free
databricks bundle deploy -t free -p orderflow-free
databricks bundle run -t free -p orderflow-free orderflow_replay
```

The bundle defaults to the `workspace` catalog. If your permitted catalog has a different name, pass `--var catalog=YOUR_CATALOG` to the bundle commands. The job creates the dedicated schema `orderflow_lakehouse`. It requires permission to create the schema and its tables. Use that schema exclusively for this sample. A second run with the same fixtures should leave the three Delta table versions unchanged.

| Table | What one row represents |
|---|---|
| `bronze_events` | One input delivery, including repeated source events, in fixture order |
| `silver_decisions` | The disposition of one distinct source event with its tenant, revision and quarantine reason |
| `gold_order_facts` | The latest accepted version of one order in one tenant after reconciliation |

Compare the two current orders in the notebook output. Retailer one has O1 at $30 and O2 at $50. Retailer two has a product and no orders. To inspect versions or quarantines, query the tables in the sample schema.

```sql
SELECT sequence, entity_version, outcome
FROM workspace.orderflow_lakehouse.silver_decisions
WHERE tenant_id = '11111111-1111-4111-8111-111111111111'
  AND entity_type = 'order' AND entity_id = 'O2'
ORDER BY sequence;

SELECT reason_code, count(*) AS events
FROM workspace.orderflow_lakehouse.silver_decisions
WHERE outcome = 'quarantined'
GROUP BY reason_code;
```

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
