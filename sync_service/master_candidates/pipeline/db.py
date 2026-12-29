"""
sync_service/master_candidates/pipeline/db.py

The pipeline talks to Postgres only through service-role RPCs.
"""
from typing import Any

import httpx

from ..config import HTTP_TIMEOUT_SUPABASE, SB_HEADERS, SUPABASE_REST


async def rpc(client: httpx.AsyncClient, name: str, args: dict[str, Any] | None = None) -> Any:
    r = await client.post(f"{SUPABASE_REST}/rpc/{name}", headers=SB_HEADERS, json=args or {},
                          timeout=HTTP_TIMEOUT_SUPABASE)
    r.raise_for_status()
    return r.json() if r.content else None


async def select(client: httpx.AsyncClient, table: str, params: dict[str, str]) -> list[dict]:
    r = await client.get(f"{SUPABASE_REST}/{table}", headers=SB_HEADERS, params=params, timeout=HTTP_TIMEOUT_SUPABASE)
    r.raise_for_status()
    return r.json()


async def insert(client: httpx.AsyncClient, table: str, rows: list[dict] | dict, *, upsert: bool = False) -> None:
    prefer = "return=minimal" + (",resolution=merge-duplicates" if upsert else "")
    r = await client.post(f"{SUPABASE_REST}/{table}", headers={**SB_HEADERS, "Prefer": prefer}, json=rows,
                          timeout=HTTP_TIMEOUT_SUPABASE)
    r.raise_for_status()


async def delete(client: httpx.AsyncClient, table: str, params: dict[str, str]) -> None:
    r = await client.delete(f"{SUPABASE_REST}/{table}", headers=SB_HEADERS, params=params, timeout=HTTP_TIMEOUT_SUPABASE)
    r.raise_for_status()
