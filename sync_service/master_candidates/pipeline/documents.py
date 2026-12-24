"""
sync_service/master_candidates/pipeline/documents.py

Reads what the search index really holds for given people. This is the only
proof that someone can be found: database state alone just says they should be.
"""
from datetime import datetime
from typing import Any

import httpx

from ..config import HTTP_TIMEOUT_TYPESENSE, TS_COLLECTION, TS_HEADERS, TYPESENSE_BASE

CHECK_FIELDS = "id,source_updated_at,indexed_at"
CHUNK = 100


async def fetch(client: httpx.AsyncClient, ids: list[str], fields: str = CHECK_FIELDS) -> dict[str, dict]:
    found: dict[str, dict] = {}
    for i in range(0, len(ids), CHUNK):
        part = ids[i:i + CHUNK]
        r = await client.post(f"{TYPESENSE_BASE}/multi_search", headers=TS_HEADERS, timeout=HTTP_TIMEOUT_TYPESENSE, json={
            "searches": [{"collection": TS_COLLECTION, "q": "*", "filter_by": f"id:[{','.join(part)}]",
                          "per_page": len(part), "include_fields": fields}]})
        r.raise_for_status()
        result = r.json()["results"][0]
        if "hits" not in result:
            raise RuntimeError(f"search index answered {result.get('code')}")
        for h in result["hits"]:
            found[h["document"]["id"]] = h["document"]
    return found


def _ts(v: Any) -> datetime | None:
    return datetime.fromisoformat(str(v).replace("Z", "+00:00")) if v else None


def state(doc: dict | None, master_updated_at: str | None) -> str:
    """missing | stale | available | undated. "undated": indexed before documents
    carried the time of the data they were built from, so it cannot be judged."""
    if doc is None:
        return "missing"
    built, now = _ts(doc.get("source_updated_at")), _ts(master_updated_at)
    if built is None or now is None:
        return "undated"
    return "stale" if built < now else "available"


async def collection_info(client: httpx.AsyncClient) -> dict[str, Any]:
    r = await client.get(f"{TYPESENSE_BASE}/collections/{TS_COLLECTION}", headers=TS_HEADERS, timeout=HTTP_TIMEOUT_TYPESENSE)
    r.raise_for_status()
    c = r.json()
    a = await client.get(f"{TYPESENSE_BASE}/aliases", headers=TS_HEADERS, timeout=HTTP_TIMEOUT_TYPESENSE)
    m = await client.get(f"{TYPESENSE_BASE}/metrics.json", headers=TS_HEADERS, timeout=HTTP_TIMEOUT_TYPESENSE)
    metrics = m.json() if m.status_code == 200 else {}
    aliases = [x["name"] for x in (a.json().get("aliases") or []) if x.get("collection_name") == TS_COLLECTION] if a.status_code == 200 else []
    return {"collection": TS_COLLECTION, "aliases": aliases, "documents": c.get("num_documents"),
            "memory_bytes": int(metrics.get("typesense_memory_active_bytes") or 0) or None}
