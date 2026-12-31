import { useEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import { recordDemoAction } from "./demoMetrics";
import "./lakehouse.css";

const repo = "https://github.com/nirajmohabey/orderflow";
const receiptPath = "/lakehouse/publication.json";

interface Receipt {
  orderflow_run_id: string;
  databricks_run_id: string;
  verified_at: string;
  interval_end: string;
  order_count: number;
  order_total_minor: number;
  currency: string;
}

function PublicationResult() {
  const [receipt, setReceipt] = useState<Receipt>();
  const [failed, setFailed] = useState(false);
  useEffect(() => {
    fetch(receiptPath)
      .then(async (response) => {
        if (!response.ok) throw Error("Receipt unavailable");
        setReceipt(await response.json());
      })
      .catch(() => setFailed(true));
  }, []);
  return (
    <section className="sheet publication" aria-labelledby="publication-title">
      <h2 id="publication-title">Verified application publication</h2>
      {receipt ? (
        <>
          <p>
            On {receipt.verified_at.slice(0, 10)} UTC, Databricks read back{" "}
            <strong>
              {receipt.order_count} orders totaling{" "}
              {new Intl.NumberFormat("en-US", {
                style: "currency",
                currency: receipt.currency,
              }).format(receipt.order_total_minor / 100)}
            </strong>{" "}
            from its managed Delta table. The order rows and totals matched the
            hosted demo retailer’s published report.
          </p>
          <dl className="lineage">
            <div>
              <dt>OrderFlow publication</dt>
              <dd>
                <code>{receipt.orderflow_run_id}</code>
              </dd>
            </div>
            <div>
              <dt>Report interval ended</dt>
              <dd>{receipt.interval_end.slice(0, 10)} UTC</dd>
            </div>
            <div>
              <dt>Databricks run</dt>
              <dd>
                <code>{receipt.databricks_run_id}</code>
              </dd>
            </div>
          </dl>
          <a href={receiptPath} onClick={() => recordDemoAction?.("receipt")}>
            Inspect the recorded receipt
          </a>
        </>
      ) : (
        <p role="status">
          {failed
            ? "The recorded receipt is unavailable."
            : "Loading the publication receipt…"}
        </p>
      )}
    </section>
  );
}
const checks = {
  postgres_parity: "Delta matches the PostgreSQL reference",
  dbt_passed: "The dbt publication checks passed",
  replay_no_new_effects: "A second replay added zero business effects",
  resumed_after_bronze: "Processing resumed after an interrupted ingest",
  last_good_preserved: "A failed gate preserved the last good publication",
} as const;

interface Replay {
  schema_version: number;
  arrivals: number;
  bronze_events: number;
  revision_count: number;
  quarantine_count: number;
  runtime: Record<"location" | "spark" | "delta" | "postgres" | "dbt", string>;
  tenant_totals: {
    tenant_id: string;
    currency: string;
    order_count: number;
    total_minor: number;
  }[];
  checks: Record<keyof typeof checks, boolean>;
}

const stores: Record<string, string> = {
  "11111111-1111-4111-8111-111111111111": "Demo retailer",
  "22222222-2222-4222-8222-222222222222": "Isolation retailer",
};

function Results({ report }: { report: Replay }) {
  const metrics = [
    ["Event arrivals", report.arrivals],
    ["Distinct events", report.bronze_events],
    ["Accepted revisions", report.revision_count],
    ["Quarantines", report.quarantine_count],
  ] as const;
  return (
    <>
      <dl className="counts">
        {metrics.map(([name, value]) => (
          <div key={name}>
            <dt>{name}</dt>
            <dd>{value}</dd>
          </div>
        ))}
      </dl>
      <div className="report-grid">
        <section className="sheet">
          <h2>Published orders</h2>
          <p>Latest accepted version of each order, grouped by retailer.</p>
          <table>
            <thead>
              <tr>
                <th scope="col">Retailer</th>
                <th scope="col">Orders</th>
                <th scope="col">Order value</th>
              </tr>
            </thead>
            <tbody>
              {report.tenant_totals.map((row) => (
                <tr key={row.tenant_id + row.currency}>
                  <th scope="row">{stores[row.tenant_id] ?? row.tenant_id}</th>
                  <td>{row.order_count}</td>
                  <td>
                    {new Intl.NumberFormat("en-US", {
                      style: "currency",
                      currency: row.currency,
                    }).format(row.total_minor / 100)}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          <details
            onToggle={(event) => {
              if (event.currentTarget.open) recordDemoAction?.("late_revision");
            }}
          >
            <summary>Trace a late revision of order O2</summary>
            <p>
              Version 3 arrived with a value of $50. Version 2 arrived later
              with a value of $45 and stayed in history. Order O2 contributes
              $50 to the published total. Order O1 supplies the other $30.{" "}
              <a
                href={repo + "/blob/main/databricks/late_orders.jsonl"}
                onClick={() => recordDemoAction?.("github_source")}
              >
                Inspect the two arrivals
              </a>
              .
            </p>
          </details>
        </section>
        <section className="sheet">
          <h2>Release checks</h2>
          <ul className="checks">
            {(Object.keys(checks) as (keyof typeof checks)[]).map((key) => (
              <li key={key}>
                <strong data-pass={report.checks[key]}>
                  {report.checks[key] ? "Pass" : "Fail"}
                </strong>
                <span>{checks[key]}</span>
              </li>
            ))}
          </ul>
        </section>
      </div>
      <footer className="runtime">
        <h2>Fixture execution record</h2>
        <p>
          Two serverless runs in Databricks Free Edition returned identical
          order totals. Unity Catalog holds three managed Delta tables.{" "}
          <a
            href={repo + "/blob/main/artifacts/lakehouse/free-edition.json"}
            onClick={() => recordDemoAction?.("github_results")}
          >
            Inspect the managed notebook results
          </a>
        </p>
        <p>
          Docker verification · Spark {report.runtime.spark} · Delta Lake{" "}
          {report.runtime.delta} · PostgreSQL {report.runtime.postgres} · dbt{" "}
          {report.runtime.dbt}
        </p>
        <a
          href="/lakehouse/acceptance.json"
          onClick={() => recordDemoAction?.("results")}
        >
          Open the result JSON
        </a>
        {" · "}
        <a
          href={repo + "/actions/workflows/lakehouse.yml"}
          onClick={() => recordDemoAction?.("github_runs")}
        >
          View Docker runs in GitHub Actions
        </a>
      </footer>
    </>
  );
}

function Lakehouse() {
  const [report, setReport] = useState<Replay>();
  const [failed, setFailed] = useState(false);
  useEffect(() => {
    fetch("/lakehouse/acceptance.json")
      .then(async (response) => {
        if (!response.ok) throw Error("Results unavailable");
        const result: Replay = await response.json();
        if (result.schema_version !== 1) throw Error("Unknown report version");
        setReport(result);
      })
      .catch(() => setFailed(true));
  }, []);
  return (
    <>
      <a className="skip" href="#replay">
        Skip to publication results
      </a>
      <header className="top">
        <div>
          <a
            className="brand"
            href="/"
            referrerPolicy="strict-origin"
            onClick={() => recordDemoAction?.("workbench")}
          >
            <img src="/favicon.svg" alt="" />
            OrderFlow
          </a>
          <a
            href="/"
            referrerPolicy="strict-origin"
            onClick={() => recordDemoAction?.("workbench")}
          >
            Operations workbench
          </a>
        </div>
      </header>
      <main id="replay">
        <div className="intro">
          <p className="kicker">Databricks · Delta Lake</p>
          <h1>OrderFlow publications in Databricks</h1>
          <p className="lede">
            Follow a report from OrderFlow’s hosted PostgreSQL database to Delta
            Lake. The on-demand job preserves the publication ID and reconciles
            each order against the source.
          </p>
          <div className="actions">
            <a
              className="primary"
              onClick={() => recordDemoAction?.("github_download")}
              href={
                repo +
                "/releases/download/lakehouse-v2/OrderFlow-Databricks.zip"
              }
            >
              Download the OrderFlow job
            </a>
            <a
              href={repo + "/tree/main/databricks"}
              onClick={() => recordDemoAction?.("github_source")}
            >
              View the source ↗
            </a>
          </div>
        </div>
        <PublicationResult />
        <details
          className="regression"
          onToggle={(event) => {
            if (
              event.target === event.currentTarget &&
              event.currentTarget.open
            )
              recordDemoAction?.("replay");
          }}
        >
          <summary>Inspect the two-retailer regression replay</summary>
          <p>
            The replay uses a fixed batch to exercise late arrivals, conflicting
            revisions and recovery in Docker and Databricks.
          </p>
          {report ? (
            <Results report={report} />
          ) : (
            <p role="status">
              {failed ? (
                <>
                  The published results could not be loaded.{" "}
                  <a
                    href={repo + "/actions"}
                    onClick={() => recordDemoAction?.("github_runs")}
                  >
                    Check the latest CI run.
                  </a>
                </>
              ) : (
                "Loading the verified replay…"
              )}
            </p>
          )}
        </details>
      </main>
    </>
  );
}

createRoot(document.getElementById("root")!).render(<Lakehouse />);
