import { useEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import "./lakehouse.css";

const repo = "https://github.com/nirajmohabey/orderflow";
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
          <details>
            <summary>Trace a late revision of order O2</summary>
            <p>
              Version 3 arrived with a value of $50. Version 2 arrived later
              with a value of $45 and stayed in history. Order O2 contributes
              $50 to the published total. Order O1 supplies the other $30.{" "}
              <a href={repo + "/blob/main/databricks/late_orders.jsonl"}>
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
        <h2>Execution record</h2>
        <p>
          Two serverless runs in Databricks Free Edition returned identical
          order totals. Unity Catalog holds three managed Delta tables.{" "}
          <a href={repo + "/blob/main/artifacts/lakehouse/free-edition.json"}>
            Inspect the managed notebook results
          </a>
        </p>
        <p>
          Docker verification · Spark {report.runtime.spark} · Delta Lake{" "}
          {report.runtime.delta} · PostgreSQL {report.runtime.postgres} · dbt{" "}
          {report.runtime.dbt}
        </p>
        <a href="/lakehouse/acceptance.json">Open the result JSON</a>
        {" · "}
        <a href={repo + "/actions/workflows/lakehouse.yml"}>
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
        Skip to replay results
      </a>
      <header className="top">
        <div>
          <a className="brand" href="/">
            <img src="/favicon.svg" alt="" />
            OrderFlow
          </a>
          <a href="/">Operations workbench</a>
        </div>
      </header>
      <main id="replay">
        <div className="intro">
          <p className="kicker">Databricks · Delta Lake</p>
          <h1>Order event replay</h1>
          <p className="lede">
            What happens to order value when events arrive late, repeat, or
            conflict? Follow a synthetic two-retailer batch through Delta Lake
            and compare the result with PostgreSQL.
          </p>
          <div className="actions">
            <a
              className="primary"
              href={
                repo +
                "/releases/download/lakehouse-v1/OrderFlow-Databricks.zip"
              }
            >
              Download Databricks project
            </a>
            <a href={repo + "/tree/main/databricks"}>View the source ↗</a>
          </div>
        </div>
        {report ? (
          <Results report={report} />
        ) : (
          <p role="status">
            {failed ? (
              <>
                The published results could not be loaded.{" "}
                <a href={repo + "/actions"}>Check the latest CI run.</a>
              </>
            ) : (
              "Loading the verified replay…"
            )}
          </p>
        )}
      </main>
    </>
  );
}

createRoot(document.getElementById("root")!).render(<Lakehouse />);
