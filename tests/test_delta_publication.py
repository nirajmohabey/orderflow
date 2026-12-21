import hashlib
import json
from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "databricks"))
from publication import check_publication, fetch_publication


def snapshot():
    return {"tenant_id": "11111111-1111-4111-8111-111111111111", "source_id": "22222222-2222-4222-8222-222222222222",
            "run_id": "33333333-3333-4333-8333-333333333333", "interval_end": "2026-11-08T00:00:00Z",
            "generation": 3, "manifest_sha256": "a" * 64, "currency": "USD", "order_count": 1,
            "order_total_minor": 2500, "order_facts": [{"entity_id": "订单一", "entity_version": 2,
            "total_minor": 2500, "currency": "USD", "status": "paid"}]}


def test_job_uses_only_a_matching_authoritative_projection(monkeypatch):
    from unittest.mock import MagicMock
    import requests
    payload = snapshot()
    digest = check_publication(json.dumps(payload))[1]
    response = MagicMock(status_code=200)
    response.__enter__.return_value = response
    response.iter_content.return_value = [json.dumps({"publication": payload}).encode()]
    get = MagicMock(return_value=response)
    monkeypatch.setattr(requests, "get", get)
    args = ("https://orderflow.example", payload["tenant_id"], "synthetic" * 5)
    assert json.loads(fetch_publication(digest, *args)) == payload
    assert get.call_args.kwargs["allow_redirects"] is False
    with pytest.raises(ValueError, match="no longer matches"):
        fetch_publication("0" * 64, *args)
    with pytest.raises(ValueError, match="no longer matches"):
        fetch_publication(digest, args[0], payload["source_id"], args[2])


def test_complete_unicode_publication_has_same_digest_after_json_reformatting():
    payload = snapshot()
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("ascii")
    assert check_publication(json.dumps(payload, indent=2, ensure_ascii=False)) == (payload, hashlib.sha256(canonical).hexdigest())


@pytest.mark.parametrize("update", [
    {"order_count": 0}, {"order_total_minor": 2501}, {"currency": "GBP"}, {"generation": True},
    {"interval_end": "2026-11-08T00:00:00"}, {"manifest_sha256": "invalid"}, {"extra": "secret"},
])
def test_rejects_invalid_or_unreconciled_publication_before_spark(update):
    with pytest.raises(ValueError):
        check_publication(json.dumps({**snapshot(), **update}))


def test_rejects_duplicate_orders_even_when_rows_match_aggregates():
    payload = snapshot()
    payload.update(order_facts=payload["order_facts"] * 2, order_count=2, order_total_minor=5000)
    with pytest.raises(ValueError, match="Duplicate order ID"):
        check_publication(json.dumps(payload))


def test_rejects_oversize_duplicate_keys_and_partial_json():
    for value in [" " * 8193, '{"run_id":1,"run_id":2}', '{"order_facts":']:
        with pytest.raises(ValueError):
            check_publication(value)
