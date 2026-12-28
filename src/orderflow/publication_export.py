"""Project the existing last-good report into the fields used by the Databricks job."""
import hashlib

from .db import primitive
from .pipeline import PREVIEW_LIMIT, PipelineError, encoded, timestamp


FACT_FIELDS = ("entity_id", "entity_version", "total_minor", "currency", "status")
LINEAGE_FIELDS = ("run_id", "source_id", "generation", "manifest_sha256")
SUMMARY_FIELDS = ("currency", "order_count", "order_total_minor")


class PublicationExportError(ValueError):
    """The tenant's latest pointer does not supply a complete, consistent snapshot."""


def project_publication(report, tenant_id):
    if report.get("has_success") is not True or not report.get("last_good"):
        raise PublicationExportError("OrderFlow has no published report for this tenant")
    good = report["last_good"]
    if "generation" not in good:
        raise PublicationExportError("The OrderFlow report reader must expose the publication generation")
    try:
        source = good["manifest"]["source"]
        identity = (source["tenant_id"], source["run_id"], source["report_owner_source_id"])
        end = timestamp(good["interval_end"])
        if identity != (str(tenant_id), good["run_id"], good["source_id"]) or timestamp(source["interval_end"]) != end:
            raise PublicationExportError("OrderFlow publication and source manifest identify different snapshots")
        if hashlib.sha256(encoded(good["manifest"])).hexdigest() != good["manifest_sha256"]:
            raise PublicationExportError("OrderFlow publication manifest failed its SHA-256 check")
        if len(good["order_facts"]) != good["summary"]["order_count"]:
            raise PublicationExportError(
                f"The report preview holds {len(good['order_facts'])} of {good['summary']['order_count']} order facts; "
                f"a partial report cannot be synchronized. The export supports at most {PREVIEW_LIMIT} orders"
            )
        return {"tenant_id": str(tenant_id), **{key: good[key] for key in LINEAGE_FIELDS},
                "interval_end": primitive(end),
                **{key: good["summary"][key] for key in SUMMARY_FIELDS},
                "order_facts": [{key: row[key] for key in FACT_FIELDS} for row in good["order_facts"]]}
    except (KeyError, TypeError, PipelineError):
        raise PublicationExportError("OrderFlow report is missing publication data") from None
