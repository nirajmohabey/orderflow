# OrderFlow

OrderFlow follows a retailer’s orders and product updates from incoming events to published warehouse reports. Operators can inspect a revision, retry a failed event, compare inventory, or see which report was kept when a quality check failed. The demo uses synthetic data.

[Open the workbench](https://orderflow-hazel.vercel.app) · [Deployment and access](docs/PRODUCTION.md) · [Map a merchant export](docs/CUSTOMER_MAPPING.md) · [Benchmark results](analysis/README.md)

## Databricks order replay

[Open the public replay report](https://orderflow-hazel.vercel.app/lakehouse) to inspect a synthetic two-retailer batch without signing in. A late $45 order revision arrives after a $50 revision. Both belong in history, and the current order is worth $50. The job reconciles revisions, quarantine reasons, and current order values with PostgreSQL before publishing to Delta Lake. The public report serves the recorded execution results.

The same Spark pipeline runs in Docker and as an on-demand Databricks Free Edition notebook job. CI regenerates the independent reference with the existing PostgreSQL worker and dbt checks. [Download the Databricks project](https://github.com/nirajmohabey/orderflow/releases/download/lakehouse-v1/OrderFlow-Databricks.zip) · [Run and inspect the job](databricks/README.md)

On December 7, 2026, the managed job returned the same two retailer totals as Docker. Unity Catalog reported three managed Delta tables. The [Free Edition run evidence](artifacts/lakehouse/free-edition.json) records the notebook outputs and hashes of the deployed transformation and reference.

## Architecture

```mermaid
flowchart LR
    A[Catalog HTTP pages] --> I[Source-authenticated durable inbox]
    B[Order events] --> I
    I --> W[Partition worker transaction]
    W --> H[Immutable entity revisions]
    W --> C[Latest current records]
    W --> R[Receipt and checkpoint]
    W --> Q[Terminal quarantine]
    H --> S[Run-scoped snapshot]
    C --> S
    S --> D[Real dbt quality checks]
    D -->|checks pass| P[Monotonic last-good publication]
    D -->|checks fail| F[Failed attempt; prior result retained]
    X[Inventory CSV] --> V[Independent reference comparison]
    P --> U[Protected FastAPI readers]
    F --> U
    V --> U
    C --> U
    H --> U
    Q --> U
    U --> UI[React operations workbench]
```

PostgreSQL row-level security and server-maintained memberships scope tenant access. A worker commits its revision/current changes, receipt, and checkpoint together. Identical source-event replay returns the existing result; changed content under an existing identity is rejected. Older entity versions stay inspectable without replacing a newer current record. Inventory reconciliation follows a separate path and does not mutate orders or products.

## Native Windows quickstart

Prerequisites: Python **3.12.14**, `uv`, Node.js supported by Vite 8, and PostgreSQL 17 command-line tools. Install the pinned Python interpreter before syncing; an older `uv` release may not have it in its download catalog. If automatic discovery fails, pass its installed executable to `uv sync --frozen --python <path-to-python.exe>`. The recorded environment uses a private PostgreSQL cluster on **127.0.0.1:55449**, with the API on **127.0.0.1:8010**. The bootstrap owns only its marked project cluster and preserves existing data/configuration.

Run from this project directory:

```powershell
uv sync --frozen
.\.venv\Scripts\python.exe scripts\bootstrap.py

Push-Location dashboard
npm ci
npm run build
Pop-Location

.\.venv\Scripts\python.exe scripts\populate_demo.py
powershell -ExecutionPolicy Bypass -File .\scripts\background.ps1 start
```

Open <http://127.0.0.1:8010>. The local identity picker offers Alpha/Beta operator and viewer memberships. Fixture sign-in appears only when the server explicitly enables both local environment and demo mode. The live deployment instead uses Neon Auth with a verified provider token and server-maintained membership; fixture tokens are disabled there.

The bootstrap creates ignored credentials and separate runtime/administrative/transform roles. If PostgreSQL tools are outside `PATH`, set `PG_BIN` to their installation directory before running it. `populate_demo.py` replays reviewed synthetic identities without resetting records. Source keys stay in private runtime files and are never requested by the browser.

Use the owned-process launcher to inspect or stop the API and worker:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\background.ps1 status
powershell -ExecutionPolicy Bypass -File .\scripts\background.ps1 stop
```

Stopping these processes preserves the native database. The launcher verifies process ownership rather than terminating arbitrary Python processes.

### Native dbt publication and inventory

Keep dbt in its own Python environment:

```powershell
uv venv .venv-dbt --python 3.12
uv pip install --python .venv-dbt\Scripts\python.exe --require-hashes -r warehouse\requirements-dbt.lock
uv pip check --python .venv-dbt\Scripts\python.exe

.\.venv\Scripts\python.exe scripts\pipeline.py daily --tenant 11111111-1111-4111-8111-111111111111 --source bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb --start 2026-11-22T00:00:00Z --end 2026-11-23T00:00:00Z --oracle fixtures\batch_oracle.json

.\.venv\Scripts\python.exe scripts\pipeline.py inventory --tenant 11111111-1111-4111-8111-111111111111 --source cccccccc-cccc-4ccc-8ccc-cccccccccccc --observed fixtures\inventory_snapshot.csv --reference fixtures\inventory_reference.csv
```

The configured transform login owns the warehouse schema and has bounded run-scoped read access. The app invokes real dbt models/tests before publishing. The original inventory fixture intentionally fails: 20 observed units versus 22 reference units, difference -2. A failed comparison is an inspectable result, not an infrastructure success claim or a healthy zero.

Airflow is a separate Linux environment, not a process inside the continuous worker. Its finite mapped DAG uses an explicit UTC data interval and fails when targets are unconfigured. Installation, manual interval configuration, connector options, and the real failure demonstration are documented in [orchestration/README.md](orchestration/README.md).

## Docker quickstart

Docker Compose provides PostgreSQL, a one-shot initializer, the API, and the worker. The API binds only loopback port 8010. Stop the native API first if it is using that port; native and container databases are separate.

```powershell
.\.venv\Scripts\python.exe scripts\docker_env.py
docker compose --env-file .env.docker up --build -d --wait
```

`docker_env.py` generates ignored local credentials and preserves an existing file. The initialized container fixture exposes the same local workspace at <http://127.0.0.1:8010>. Database and object volumes persist between ordinary restarts.

The optional batch image runs the same finite pipeline CLI with a separate locked dbt environment:

```powershell
docker compose --env-file .env.docker --profile batch run --build --rm batch daily --tenant 11111111-1111-4111-8111-111111111111 --source bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb --start 2026-11-22T00:00:00Z --end 2026-11-23T00:00:00Z --oracle fixtures/batch_oracle.json

docker compose --env-file .env.docker --profile batch run --rm batch inventory --tenant 11111111-1111-4111-8111-111111111111 --source cccccccc-cccc-4ccc-8ccc-cccccccccccc --observed fixtures/inventory_snapshot.csv --reference fixtures/inventory_reference.csv
```

This batch CLI is distinct from scheduling the Airflow DAG. The container stack and real dbt batch have local execution evidence; inspect the recorded artifacts for their exact scope. Stop the Compose services without deleting persistent volumes:

```powershell
docker compose --env-file .env.docker down
```

## Operator workflow

1. **Overview:** inspect current snapshot totals and committed freshness. An order contributes its latest version once; this amount is not cumulative sales. Pending work includes pending and retry-wait events.
2. **Current products/orders:** inspect tenant-scoped keyset pages. Product detail separates raw revisions from curated half-open effective intervals. Dot segments, slashes, Unicode identifiers, large versions, and aggregate minor-unit amounts retain their meaning.
3. **Event inbox/source health:** filter exact states and sources, inspect attempts and integrity hashes, and distinguish durable acceptance from materialization.
4. **Recovery:** only an operator can request a retry, and only for a retry-wait event without a terminal receipt. The UI re-reads an event after an uncertain response before offering another action. A terminal quarantine requires corrected source data under a new event identity/version.
5. **Runs/reports:** inspect the latest attempt separately from the prior successful publication. Staleness can reflect age or a newer failed attempt; no initial success is explicitly represented.
6. **Inventory:** compare independent observed/reference identities, presence flags, and per-SKU quantities. A zero net quantity difference does not prove individual rows match.

Tokens remain in browser memory. Tenant changes immediately remove prior workspace data, cancel reads, and reject delayed responses. Loading, empty, unavailable, expired-session, and retained-prior-view states are explicit. The browser is an inspection client; API authorization and PostgreSQL remain the enforcement boundaries.

## Verification and evidence

Use the current machine-readable reports rather than copying a whole-suite count into documentation. The native and Linux suites are still distinct records; an earlier count is not a claim about a later source revision.

```powershell
.\.venv\Scripts\python.exe scripts\run_tests.py --label windows --junitxml artifacts/checks/full-suite.xml -q
.\.venv\Scripts\python.exe scripts\run_tests.py --label windows --harness acceptance
.\.venv\Scripts\python.exe scripts\run_tests.py --label windows --harness recovery
.\.venv\Scripts\python.exe scripts\run_tests.py --label windows --harness backup

Push-Location dashboard
npm run build
npm run check:format
npm audit
npm run test:browser
npm run test:live
Pop-Location
```

The test runner binds each result to unchanged source, SQL, dependency and fixture bytes; the release manifest requires the matching source-proof files. See [docs/CHECKS.md](docs/CHECKS.md) for Linux runs, release gates and packaging. The independent fixture oracle, process-recovery harness, and backup verifier create only their own fresh databases and verify connected destinations. They do not reset the configured serving database. Pytest uses its configured isolated test destinations. The real browser journey is read-only for domain records; its POSTs are gated fixture sign-ins. Retry UI races are tested separately through intercepted APIs, while backend tests verify actual authorization and transactional effects.

The browser scripts use installed Google Chrome. Video recording additionally needs Playwright's private helper (`npx playwright install ffmpeg` from `dashboard`). See [dashboard/README.md](dashboard/README.md) for frontend details.

Evidence entry points:

| Artifact | Scope |
| --- | --- |
| [artifacts/production-2026-11-23/](artifacts/production-2026-11-23/) | Versioned hosted, current native, source/security and recovery evidence; separate from the historical local release below |
| [artifacts/checks/](artifacts/checks/) | Current pytest/JUnit, independent fixture oracle, recovery, bootstrap, and backup/restore reports |
| [artifacts/pipeline/](artifacts/pipeline/) | Real dbt execution, publication preservation, inventory, and object provenance |
| [artifacts/dashboard/browser-results.json](artifacts/dashboard/browser-results.json) | Built React app with isolated intercepted APIs; source hashes and accessibility states |
| [artifacts/dashboard/live/live-results.json](artifacts/dashboard/live/live-results.json) | Actual HTTP/PostgreSQL browser journeys, video path, observed publication state, and serving preservation |
| [artifacts/security/](artifacts/security/) | Dependency graphs, advisory/source checks, and review evidence |
| [artifacts/ci/](artifacts/ci/) | Local CI-helper proofs; remote workflow results only when actually executed |

The CI workflow is [.github/workflows/acceptance.yml](.github/workflows/acceptance.yml). A committed workflow is configuration; inspect its run evidence before claiming a remote green run. Core/API, pipeline, independent-oracle, recovery, browser, and accessibility counts are different denominators and must not be summed into one quality score.

The recorded v1 benchmark remains historical evidence: its complete10k gate passed, but the100k matrix is not verified. One completed timed workload exceeded the30-minute fixture-token lifetime and failed its final authenticated API assertions; that failed result is preserved. A quota-blocked retry was not replaced with invented evidence. The separate v2 matrix has now passed six 10k and six 100k trials on its own recorded Linux source. Its fresh credentials are obtained after timing. See [analysis/README.md](analysis/README.md) for source pins, validated raw evidence, latency/backlog limits and the preserved v1 failure.

## Scope, hosting, and source visibility

All retailer identities, source records, inventory references, and measured workloads are synthetic. Local and container verification establishes the recorded behavior, not customer adoption, unattended production readiness, or business lift. Automated accessibility scans cover recorded states and do not establish full WCAG conformance.

The backend is publicly hosted at [orderflow-hazel.vercel.app](https://orderflow-hazel.vercel.app), with Neon-managed identity and restricted database roles. Hosted objects/manifests are immutable PostgreSQL bytea records, separately from the local object adapter. Actual source authentication, Queue processing, dbt publication/failure retention and inventory reconciliation were exercised against that alias. The portfolio video remains an older local demonstration. Injected-client S3 contract tests are not actual AWS execution, and no real merchant or customer integration is claimed. Airflow is exercised in local/Linux CI; the hosted path uses finite Queue phases.

The [source repository is public](https://github.com/nirajmohabey/orderflow), with owner-approved GitHub-to-Vercel automatic deployment from `main`. Do not commit `.env`, `.env.docker`, `.runtime`, source keys, private backups, tokens, or raw credentials. Public evidence contains bounded, redacted results. Free quotas, cold starts, provider/email availability and daily repair scheduling remain operating limits; no uptime SLA or zero-vulnerability guarantee is claimed.
