"""Publish a complete, reconciled OrderFlow report into managed Delta storage."""
from datetime import datetime
from hashlib import sha256
import json
import re
from typing import Literal
from uuid import UUID

from pydantic import Field, StrictInt, field_validator, model_validator

from orderflow.schemas import ExactModel, MAX_INTEGER, MAX_MONEY, strict_json, valid_text


def fetch_publication(publication_id, origin, tenant_id, token):
    """Read the current projection using only job-owned configuration."""
    import requests
    if not re.fullmatch(r"[0-9a-f]{64}", publication_id):
        raise ValueError("A publication ID is required")
    if not re.fullmatch(r"https://[A-Za-z0-9.-]+/?", origin) or len(token) < 32:
        raise ValueError("Invalid export configuration")
    with requests.get(origin.rstrip("/") + "/v1/integrations/databricks/publication",
                      headers={"Authorization": "Bearer " + token}, allow_redirects=False,
                      stream=True, timeout=20) as response:
        if response.status_code != 200:
            raise ValueError("Publication unavailable")
        body = bytearray()
        for chunk in response.iter_content(16384):
            if len(body) + len(chunk) > 262144:
                raise ValueError("Publication exceeds the size limit")
            body.extend(chunk)
    projection = strict_json(bytes(body))["publication"]
    raw = json.dumps(projection, sort_keys=True, separators=(",", ":"), allow_nan=False)
    payload, digest = check_publication(raw)
    if payload["tenant_id"] != tenant_id or digest != publication_id:
        raise ValueError("Publication no longer matches this tenant and run")
    return raw


class OrderFact(ExactModel):
    entity_id: str = Field(min_length=1, max_length=200)
    entity_version: StrictInt = Field(ge=1, le=MAX_INTEGER)
    total_minor: StrictInt = Field(ge=0, le=MAX_MONEY)
    currency: str = Field(pattern=r"^[A-Z]{3}$")
    status: Literal["placed", "paid", "cancelled", "fulfilled"]
    _text = field_validator("entity_id")(valid_text)


class Publication(ExactModel):
    tenant_id: str
    run_id: str
    source_id: str
    interval_end: str
    generation: StrictInt = Field(ge=1, le=MAX_INTEGER)
    manifest_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    currency: str = Field(pattern=r"^[A-Z]{3}$")
    order_count: StrictInt = Field(ge=0)
    order_total_minor: StrictInt = Field(ge=0, le=MAX_INTEGER)
    order_facts: list[OrderFact]

    @field_validator("tenant_id", "run_id", "source_id")
    @classmethod
    def canonical_uuid(cls, value):
        if str(UUID(value)) != value:
            raise ValueError("Lineage IDs must use canonical UUIDs")
        return value

    @field_validator("interval_end")
    @classmethod
    def utc_interval(cls, value):
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})", value):
            raise ValueError("interval_end requires a timestamp with a time zone")
        datetime.fromisoformat(value.replace("Z", "+00:00"))
        return value

    @model_validator(mode="after")
    def reconcile(self):
        if len(self.order_facts) != self.order_count or sum(row.total_minor for row in self.order_facts) != self.order_total_minor:
            raise ValueError("Order rows do not match the published count and total")
        if len({row.entity_id for row in self.order_facts}) != self.order_count:
            raise ValueError("Duplicate order ID in publication")
        if any(row.currency != self.currency for row in self.order_facts):
            raise ValueError("Order currency differs from the publication")
        return self


def check_publication(publication_json):
    raw = publication_json.encode("utf-8")
    if len(raw) > 8192:
        raise ValueError("Published report exceeds the 8 KiB job input limit")
    payload = Publication.model_validate(strict_json(raw), strict=True).model_dump()
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("ascii")
    return payload, sha256(canonical).hexdigest()


SCHEMA = """tenant_id STRING, run_id STRING, source_id STRING, interval_end STRING, generation BIGINT,
    manifest_sha256 STRING, currency STRING, order_count BIGINT, order_total_minor BIGINT,
    order_facts ARRAY<STRUCT<entity_id: STRING, entity_version: BIGINT, total_minor: BIGINT,
    currency: STRING, status: STRING>>, publication_sha256 STRING"""


def publish(spark, namespace, publication_json):
    payload, digest = check_publication(publication_json)
    if not re.fullmatch(r"[A-Za-z_]\w*(\.[A-Za-z_]\w*)?", namespace, flags=re.ASCII):
        raise ValueError("Use a schema or catalog.schema composed of simple identifiers")
    ns = ".".join(f"`{part}`" for part in namespace.split("."))
    history, latest, facts = (f"{ns}.{name}" for name in
                              ("report_publications", "latest_report_publications", "published_order_facts"))
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {ns}")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {history} ({SCHEMA}) USING DELTA")
    # Rank snapshots before exploding orders, so an empty publication clears only its tenant's facts.
    spark.sql(f"""CREATE VIEW IF NOT EXISTS {latest} AS SELECT tenant_id,run_id,source_id,interval_end,
        generation,manifest_sha256,currency,order_count,order_total_minor,order_facts,publication_sha256
        FROM (SELECT *,row_number() OVER (PARTITION BY tenant_id
              ORDER BY cast(interval_end AS TIMESTAMP) DESC,generation DESC) AS position FROM {history})
        WHERE position=1""")
    spark.sql(f"""CREATE VIEW IF NOT EXISTS {facts} AS SELECT tenant_id,run_id,source_id,interval_end,
        generation,manifest_sha256,publication_sha256,order_fact.* FROM {latest}
        LATERAL VIEW explode(order_facts) expanded AS order_fact""")

    incoming = {**payload, "publication_sha256": digest}
    spark.createDataFrame([incoming], schema=SCHEMA).createOrReplaceTempView("incoming_orderflow_publication")
    spark.sql(f"""MERGE INTO {history} AS target USING incoming_orderflow_publication AS source
        ON target.tenant_id=source.tenant_id AND (target.run_id=source.run_id OR target.generation=source.generation)
        WHEN NOT MATCHED THEN INSERT *""")
    stored = spark.sql(f"SELECT * FROM {history} WHERE tenant_id=:tenant AND run_id=:run",
                       args={"tenant": payload["tenant_id"], "run": payload["run_id"]}).collect()
    if len(stored) != 1 or stored[0].asDict(recursive=True) != incoming:
        raise ValueError("Stored Delta publication conflicts with the PostgreSQL snapshot")
    return {"state": "passed", "mode": "publication",
            **{key: value for key, value in stored[0].asDict().items() if key != "order_facts"}}
