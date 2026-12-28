"""
sync_service/master_candidates/pipeline/failures.py

Durable list of work that failed (public.pipeline_failures, migration CP05).

A checkpoint may move past a failed item only after record() returned: it
raises when the item could not be stored, so the caller keeps its cursor.
Attempts and backoff are computed in the database, atomically, so two
workers cannot reset each other's count.
"""
import logging
from typing import Any

import httpx

from ..config import HTTP_TIMEOUT_SUPABASE, SB_HEADERS, SUPABASE_REST

logger = logging.getLogger(__name__)

STAGES = ("capture", "full_profile", "master", "index")


async def _rpc(client: httpx.AsyncClient, name: str, args: dict[str, Any]) -> Any:
    r = await client.post(f"{SUPABASE_REST}/rpc/{name}", headers=SB_HEADERS, json=args,
                          timeout=HTTP_TIMEOUT_SUPABASE)
    r.raise_for_status()
    return r.json() if r.content else None


async def record(client: httpx.AsyncClient, stage: str, failures: list[dict]) -> None:
    """failures: [{"id", "error", "permanent"?}]. Raises if not stored."""
    if failures:
        await _rpc(client, "pipeline_record_failures", {"p_stage": stage, "p_rows": [
            {"ref_id": f["id"], "category": f.get("category") or categorize(f["error"]),
             "message": f["error"][:300], "permanent": bool(f.get("permanent"))} for f in failures]})


async def resolve(client: httpx.AsyncClient, stage: str, ids: list[str]) -> None:
    if ids:
        await _rpc(client, "pipeline_resolve_failures", {"p_stage": stage, "p_ids": ids})


async def due(client: httpx.AsyncClient, stage: str, limit: int) -> list[str]:
    """Ids whose next retry time has passed, oldest first."""
    r = await client.get(
        f"{SUPABASE_REST}/pipeline_failures",
        params={"select": "ref_id", "stage": f"eq.{stage}", "status": "eq.retrying",
                "next_retry_at": "lte.now", "order": "next_retry_at.asc", "limit": str(limit)},
        headers=SB_HEADERS, timeout=HTTP_TIMEOUT_SUPABASE)
    r.raise_for_status()
    return [row["ref_id"] for row in r.json()]


def categorize(error: str) -> str:
    """Stable machine names; the UI turns them into sentences."""
    e = error.lower()
    if "57014" in e or "timeout" in e:
        return "timeout"
    if "23505" in e:
        return "duplicate_key"
    if "optimistic_concurrency" in e or "source_changed" in e:
        return "concurrent_update"
    if "missing_encrypted_username" in e:
        return "missing_identifier"
    if "map_row_failed" in e or "transform_failed" in e:
        return "bad_source_data"
    if e.startswith(("connect", "read", "write", "remoteprotocol", "pool")) or "http_5" in e or "http_429" in e:
        return "service_unavailable"
    if e.startswith(("400", "404", "422")):
        return "rejected_by_search_index"
    if e.startswith(("408", "429", "5")) or "no_result_line" in e:
        return "search_index_unavailable"
    return "other"
