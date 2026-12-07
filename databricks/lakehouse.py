"""Bounded, replayable OrderFlow fixture pipeline for Spark SQL and Delta Lake."""
import json
from pathlib import Path
import re

from orderflow.schemas import (
    Envelope, canonical_envelope, canonical_payload, partition_key, strict_json,
)


BRONZE_SCHEMA = """sequence INT, tenant_id STRING, source_id STRING, source_event_id STRING,
    entity_type STRING, entity_id STRING, entity_version BIGINT, effective_at STRING,
    envelope_json STRING, payload_json STRING, authoritative BOOLEAN, tenant_currency STRING"""
REFERENCE_KEYS = ("current_orders", "revisions", "quarantines", "tenant_totals")
MAX_ARRIVALS = 1000


def _input(fixtures):
    metadata = json.loads((fixtures / "seed_metadata.json").read_text(encoding="utf-8"))
    currencies = {t["tenant_id"]: t["currency"] for t in metadata["tenants"]}
    sources = {(s["tenant_id"], s["source_id"]) for s in metadata["sources"]}
    authorities = {(a["tenant_id"], a["entity_type"]): a["source_id"] for a in metadata["authorities"]}
    order = json.loads((fixtures / "expected_state.json").read_text(encoding="utf-8"))["sequence"]
    paths = [fixtures / name for name in order] + [fixtures.parent / "databricks" / "late_orders.jsonl"]
    rows = []
    identities = {}
    for path in paths:
        for line in path.read_bytes().splitlines():
            record = strict_json(line)
            source = record["source_id"]
            event = Envelope.model_validate(record["envelope"])
            tenant = str(event.tenant_id)
            if (tenant, source) not in sources or event.partition_key != partition_key(event.entity_type, event.entity_id):
                raise ValueError(f"Unregistered source or invalid partition in {path.name}")
            canonical = canonical_envelope(event).decode("utf-8")
            identity = (tenant, source, event.source_event_id)
            if identities.setdefault(identity, canonical) != canonical:
                raise ValueError(f"event_identity_conflict: {event.source_event_id}")
            if len(rows) >= MAX_ARRIVALS:
                raise ValueError(f"Fixture replay supports at most {MAX_ARRIVALS} arrivals")
            rows.append((len(rows) + 1, tenant, source, event.source_event_id, event.entity_type,
                         event.entity_id, event.entity_version, event.effective_at.isoformat().replace("+00:00", "Z"),
                         canonical, canonical_payload(event).decode("utf-8"),
                         authorities.get((tenant, event.entity_type)) == source, currencies[tenant]))
    if not rows:
        raise ValueError("Fixture contains no arrivals")
    return rows, currencies


# Deduplicate source deliveries before reserving the first authoritative version
# meaning. The fold checks effective time against previously *accepted* versions.
# Equal effective times at different versions are valid. sequence is delivery
# order, never event time. The fold is per tenant/entity in this bounded replay.
def _decisions(spark, bronze):
    return spark.sql(f"""
        WITH delivered AS (
          SELECT *, row_number() OVER (
            PARTITION BY tenant_id, source_id, source_event_id ORDER BY sequence
          ) AS delivery FROM {bronze}
        ), claimed AS (
          SELECT *, first_value(payload_json) OVER claim AS first_payload,
                    first_value(effective_at) OVER claim AS first_effective
          FROM delivered WHERE delivery = 1
          WINDOW claim AS (PARTITION BY tenant_id, source_id, entity_type, entity_id, entity_version
                           ORDER BY sequence ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
        ), candidates AS (
          SELECT *, CASE
            WHEN NOT authoritative THEN 'source_not_authoritative'
            WHEN payload_json <> first_payload OR effective_at <> first_effective THEN 'entity_version_conflict'
            WHEN get_json_object(payload_json, '$.currency') <> tenant_currency THEN 'tenant_currency_mismatch'
          END AS reason FROM claimed
        ), grouped AS (
          SELECT tenant_id, entity_type, entity_id,
                 sort_array(collect_list(named_struct('seq', sequence, 'v', entity_version,
                            't', cast(effective_at AS TIMESTAMP), 'reason', reason))) AS arrivals
          FROM candidates GROUP BY tenant_id, entity_type, entity_id
        ), folded AS (
          SELECT explode(aggregate(arrivals,
            cast(array() AS ARRAY<STRUCT<seq:INT,v:BIGINT,t:TIMESTAMP,decision:STRING>>),
            (history, e) -> concat(history, array(named_struct('seq', e.seq, 'v', e.v, 't', e.t,
              'decision', CASE
                WHEN e.reason IS NOT NULL THEN e.reason
                WHEN exists(history, h -> h.decision IN ('applied_current','history_only') AND h.v = e.v)
                    THEN 'duplicate_revision'
                WHEN exists(history, h -> h.decision IN ('applied_current','history_only') AND
                    ((h.v < e.v AND h.t > e.t) OR (h.v > e.v AND h.t < e.t))) THEN 'effective_time_conflict'
                WHEN exists(history, h -> h.decision IN ('applied_current','history_only') AND h.v > e.v)
                    THEN 'history_only'
                ELSE 'applied_current' END))))) AS result FROM grouped
        )
        SELECT c.sequence,c.tenant_id,c.source_id,c.source_event_id,c.entity_type,c.entity_id,
               c.entity_version,c.effective_at,c.payload_json,
               CASE WHEN f.result.decision IN ('applied_current','history_only','duplicate_revision')
                    THEN f.result.decision ELSE 'quarantined' END AS outcome,
               CASE WHEN f.result.decision NOT IN ('applied_current','history_only','duplicate_revision')
                    THEN f.result.decision END AS reason_code
        FROM candidates c JOIN folded f ON c.sequence = f.result.seq
    """)


def _persist_history(spark, name, candidate):
    """Only immutable suffixes may extend the bronze or silver delivery log."""
    if not spark.catalog.tableExists(name):
        candidate.write.format("delta").saveAsTable(name)
        return
    prior = spark.table(name).orderBy("sequence").limit(MAX_ARRIVALS + 1).collect()
    new = candidate.orderBy("sequence").collect()
    if new[:len(prior)] != prior:
        raise ValueError(f"Replay does not extend the immutable history in {name}")
    if len(new) > len(prior):
        candidate.where(f"sequence > {prior[-1].sequence if prior else 0}").write.insertInto(name)


def check_reference(result, reference):
    """Gate on complete row multisets, including tenants with zero orders."""
    def compare(rows):
        return sorted(json.dumps(row, sort_keys=True, separators=(",", ":")) for row in rows)
    for key in REFERENCE_KEYS:
        if compare(result[key]) != compare(reference[key]):
            raise ValueError(f"PostgreSQL/dbt reconciliation failed for {key}")


def run(spark, namespace, fixtures: Path, *, after_bronze=None, before_publish=None):
    """Run a single-writer replay in a dedicated schema and publish validated facts.

    The default gate reads the frozen PostgreSQL/dbt reference. CI can supply a
    stricter callback to compare with a freshly materialized PostgreSQL database.
    """
    if not re.fullmatch(r"[A-Za-z_]\w*(\.[A-Za-z_]\w*)?", namespace, flags=re.ASCII):
        raise ValueError("Use a SQL schema or catalog.schema composed of simple identifiers")
    ns = ".".join(f"`{part}`" for part in namespace.split("."))
    bronze, silver, gold = (f"{ns}.{name}" for name in ("bronze_events", "silver_decisions", "gold_order_facts"))
    rows, currencies = _input(fixtures)
    reference = json.loads((fixtures.parent / "databricks" / "reference.json").read_text(encoding="utf-8"))
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {ns}")
    _persist_history(spark, bronze, spark.createDataFrame(rows, schema=BRONZE_SCHEMA))
    if after_bronze is not None:
        after_bronze()

    _persist_history(spark, silver, _decisions(spark, bronze))
    decisions = spark.table(silver).orderBy("sequence").collect()
    candidate = spark.sql(f"""
        SELECT tenant_id, entity_id, entity_version,
               cast(get_json_object(payload_json, '$.total_minor') AS BIGINT) AS total_minor,
               get_json_object(payload_json, '$.currency') AS currency,
               get_json_object(payload_json, '$.status') AS status
        FROM (SELECT *, row_number() OVER (PARTITION BY tenant_id,entity_id ORDER BY entity_version DESC) AS rn
              FROM {silver} WHERE entity_type = 'order' AND outcome IN ('applied_current','history_only'))
        WHERE rn = 1
    """)
    orders = [r.asDict() for r in candidate.orderBy("tenant_id", "entity_id").collect()]
    totals = {k: {"tenant_id": k, "currency": v, "order_count": 0, "total_minor": 0}
              for k, v in sorted(currencies.items())}
    for order in orders:
        totals[order["tenant_id"]]["order_count"] += 1
        totals[order["tenant_id"]]["total_minor"] += order["total_minor"]
    revisions, quarantines = [], []
    for row in decisions:
        identity = {"tenant_id": row.tenant_id, "source_id": row.source_id, "source_event_id": row.source_event_id}
        if row.outcome == "quarantined":
            quarantines.append({**identity, "reason_code": row.reason_code})
        elif row.outcome in ("applied_current", "history_only"):
            revisions.append({**identity, "entity_type": row.entity_type, "entity_id": row.entity_id,
                              "entity_version": row.entity_version, "effective_at": row.effective_at,
                              "payload": json.loads(row.payload_json)})
    result = {"arrivals": len(rows), "bronze_events": len(decisions), "revision_count": len(revisions),
              "quarantine_count": len(quarantines), "current_orders": orders, "revisions": revisions,
              "quarantines": quarantines, "tenant_totals": list(totals.values())}
    check_reference(result, reference)
    if before_publish is not None:
        before_publish(result)
    existing = None
    if spark.catalog.tableExists(gold):
        existing = [r.asDict() for r in spark.table(gold).orderBy("tenant_id", "entity_id").collect()]
    if existing is None:
        candidate.write.format("delta").saveAsTable(gold)
    elif existing != orders:
        # Replace the contents in one Delta transaction; retain the same table
        # and its history across consecutive validated releases.
        candidate.write.mode("overwrite").insertInto(gold)
    return result
