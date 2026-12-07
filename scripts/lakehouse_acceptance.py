"""Run the bundled Databricks transformation on real local Delta tables and verify publication."""
import argparse
import json
import shutil
import sys
import tempfile
import time
from pathlib import Path
from uuid import uuid4

from pyspark.sql import SparkSession

from orderflow.pipeline import read_latest_report
from lakehouse_postgres import ROOT, build_reference
from sync_publication import compact, select_publication

sys.path.insert(0, str(ROOT / "databricks"))
from lakehouse import check_reference, run
from publication import publish

NAMESPACE = "orderflow_replay"
TABLES = ("bronze_events", "silver_decisions", "gold_order_facts")


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def table_versions(spark):
    return {
        name: spark.sql(f"DESCRIBE HISTORY {NAMESPACE}.{name}").select("version").first().version
        for name in TABLES
    }


def reject_unreconciled_revision(spark, stage):
    # Advance an actual candidate past the last good $50 O2 without changing the independent oracle.
    fixture_dir = stage / "fixtures"
    shutil.copytree(ROOT / "fixtures", fixture_dir)
    job_dir = stage / "databricks"
    job_dir.mkdir()
    shutil.copy(ROOT / "databricks/reference.json", job_dir)
    suffix = ROOT / "databricks/late_orders.jsonl"
    arrivals = suffix.read_text().splitlines()
    extra = json.loads(arrivals[0])
    extra["envelope"].update(source_event_id="order-2-v4-unreconciled", entity_version=4,
                             effective_at="2026-11-06T12:00:00Z", occurred_at="2026-11-06T12:00:00Z")
    extra["envelope"]["payload"]["total_minor"] = 9900
    (job_dir / suffix.name).write_text("\n".join([*arrivals, json.dumps(extra)]) + "\n", encoding="utf-8")
    try:
        run(spark, NAMESPACE, fixture_dir)
    except ValueError as error:
        if "PostgreSQL/dbt reconciliation failed" not in str(error):
            raise
    else:
        raise RuntimeError("Published an unreconciled higher order revision")


def publish_reviewed_revision(spark, stage, previous_version, previous_orders):
    # Hand-specified v4 expectations extend the PostgreSQL baseline only for this
    # isolated time-travel test. The public PostgreSQL reference stays unchanged.
    reference_path = stage / "databricks/reference.json"
    expected = json.loads(reference_path.read_text(encoding="utf-8"))
    old_revision = next(row for row in expected["revisions"] if row["source_event_id"] == "order-2-v3")
    expected["revisions"].append({
        **old_revision, "entity_version": 4, "source_event_id": "order-2-v4-unreconciled",
        "effective_at": "2026-11-06T12:00:00Z", "payload": {**old_revision["payload"], "total_minor": 9900},
    })
    tenant = old_revision["tenant_id"]
    order = next(o for o in expected["current_orders"] if o["tenant_id"] == tenant and o["entity_id"] == "O2")
    order.update(entity_version=4, total_minor=9900)
    total = next(t for t in expected["tenant_totals"] if t["tenant_id"] == tenant)
    total["total_minor"] = 12900
    reference_path.write_text(json.dumps(expected), encoding="utf-8")

    run(spark, NAMESPACE, stage / "fixtures")
    gold = NAMESPACE + ".gold_order_facts"
    latest = spark.sql(f"DESCRIBE HISTORY {gold}").select("version").first().version
    require(latest == previous_version + 1, "Validated v4 did not make exactly one new Delta commit")
    actual = [row.asDict() for row in spark.table(gold).orderBy("tenant_id", "entity_id").collect()]
    require(actual == expected["current_orders"], "Validated v4 was not published to the existing gold table")
    prior = spark.read.option("versionAsOf", previous_version).table(gold).orderBy("tenant_id", "entity_id")
    require([row.asDict() for row in prior.collect()] == previous_orders, "Gold table lost its prior validated version")
    print(f"Verified synthetic v4 gold publication at Delta version {latest} and time travel to {previous_version}")


def check_connected_publication(spark, totals):
    reports = {}
    for row in totals:
        tenant = row["tenant_id"]
        payload, digest = select_publication(read_latest_report(tenant), tenant)
        receipt = publish(spark, NAMESPACE, compact(payload))
        require(receipt["publication_sha256"] == digest and receipt["order_count"] == row["order_count"],
                "Delta receipt differs from the PostgreSQL publication")
        reports[tenant] = payload
    populated, = (report for report in reports.values() if report["order_count"] > 0)
    empty, = (report for report in reports.values() if report["order_count"] == 0)

    def current():
        return {r.tenant_id: r.run_id for r in spark.table(NAMESPACE + ".latest_report_publications").collect()}

    require(current() == {tenant: report["run_id"] for tenant, report in reports.items()}, "Missing tenant publication")
    require(spark.table(NAMESPACE + ".published_order_facts").count() == populated["order_count"], "Missing current facts")
    publish(spark, NAMESPACE, compact(populated))
    require(spark.table(NAMESPACE + ".report_publications").count() == len(reports), "Retry duplicated a report")
    conflict = {**populated, "manifest_sha256": "0" * 64}
    try:
        publish(spark, NAMESPACE, compact(conflict))
    except ValueError as error:
        require("conflicts" in str(error), "Unexpected conflict error")
    else:
        raise RuntimeError("Replaced a published run with a different manifest")

    # Same interval, higher generation wins even if it contains zero orders.
    # Different tenants can legitimately use the same run ID in independent installations.
    replacement = {**populated, "run_id": empty["run_id"], "generation": populated["generation"] + 1,
                   "order_count": 0, "order_total_minor": 0, "order_facts": []}
    publish(spark, NAMESPACE, compact(replacement))
    older = {**populated, "run_id": str(uuid4()), "generation": replacement["generation"] + 1,
             "interval_end": "2026-11-07T00:00:00Z"}
    publish(spark, NAMESPACE, compact(older))
    require(current() == {populated["tenant_id"]: replacement["run_id"], empty["tenant_id"]: empty["run_id"]},
            "Out-of-order report changed the current tenant publication")
    require(spark.table(NAMESPACE + ".published_order_facts").count() == 0, "Empty report retained stale facts")
    print("Verified PostgreSQL publications, Delta readback, replay, tenant isolation, and publication ordering")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--verify", type=Path, help="Require the reviewed public evidence to match this independent rerun")
    args = parser.parse_args()
    start = time.monotonic()
    reference, database = build_reference()
    check_reference(reference, json.loads((ROOT / "databricks/reference.json").read_text()))
    with tempfile.TemporaryDirectory(prefix="orderflow-delta-") as temporary:
        stage = Path(temporary)
        spark = (SparkSession.builder.master("local[2]").appName("OrderFlow fixture reconciliation")
                 .config("spark.ui.enabled", "false")
                 .config("spark.sql.session.timeZone", "UTC")
                 .config("spark.sql.shuffle.partitions", "2")
                 .config("spark.databricks.delta.snapshotPartitions", "2")
                 .config("spark.sql.warehouse.dir", (stage / "warehouse").as_uri())
                 .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                 .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                 .getOrCreate())
        try:
            spark.sparkContext.setLogLevel("WARN")
            fixtures = ROOT / "fixtures"
            class InterruptedReplay(Exception):
                pass

            def interrupt():
                raise InterruptedReplay

            try:
                run(spark, NAMESPACE, fixtures, after_bronze=interrupt)
            except InterruptedReplay:
                require(spark.table(NAMESPACE + ".bronze_events").count() == 16, "Missing durable bronze rows after interruption")
                require(not spark.catalog.tableExists(NAMESPACE + ".gold_order_facts"), "Published before resuming")
            else:
                raise RuntimeError("Interruption injection never executed")

            def check_fresh(result):
                check_reference(result, reference)

            result = run(spark, NAMESPACE, fixtures, before_publish=check_fresh)
            versions = table_versions(spark)
            published = [row.asDict() for row in spark.table(NAMESPACE + ".gold_order_facts").orderBy("tenant_id","entity_id").collect()]
            require(published == result["current_orders"], "Published Delta rows differ from the validated candidate")
            replay = run(spark, NAMESPACE, fixtures, before_publish=check_fresh)
            require(result == replay and table_versions(spark) == versions, "Duplicate replay changed Delta state")
            reject_unreconciled_revision(spark, stage)
            after = table_versions(spark)
            rows = [row.asDict() for row in spark.table(NAMESPACE + ".gold_order_facts").orderBy("tenant_id","entity_id").collect()]
            require(after["silver_decisions"] > versions["silver_decisions"], "Fault failed to stage a different candidate")
            require(rows == published and after["gold_order_facts"] == versions["gold_order_facts"],
                    "Failed reconciliation replaced the last good publication")
            publish_reviewed_revision(spark, stage, versions["gold_order_facts"], published)
            check_connected_publication(spark, reference["tenant_totals"])
            from importlib.metadata import version
            report = {
                "schema_version": 1,
                "runtime": {"location": "Local Spark and PostgreSQL", "spark": spark.version,
                            "delta": version("delta-spark"), "postgres": database["postgres"], "dbt": database["dbt"]},
                **{key: result[key] for key in ("arrivals","bronze_events","revision_count","quarantine_count","tenant_totals")},
                "dbt_tests_by_tenant": database["dbt_tests_by_tenant"],
                "checks": {"postgres_parity": True, "dbt_passed": True, "replay_no_new_effects": True,
                           "resumed_after_bronze": True, "last_good_preserved": True},
            }
        finally:
            spark.stop()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    if args.verify:
        require(json.loads(args.verify.read_text()) == report, "Reviewed public evidence differs from current run")
    print(json.dumps({"passed": True, "elapsed_seconds": round(time.monotonic()-start, 2), **report}))


if __name__ == "__main__":
    main()
