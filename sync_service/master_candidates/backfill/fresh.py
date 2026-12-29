"""
sync_service/master_candidates/backfill/fresh.py

Makes sure an older copy of a person is never the last one written.

A page of people is read first and written over the next seconds or minutes.
If somebody is captured again in between, another worker may already have
written the newer version, and this one would then put the older one on top,
with nothing left to notice it. So after writing, and before the queue row or
the cursor moves on, the stored change dates are read once more for the whole
batch. Whoever changed since is written again from the current row.

Why that is enough: a worker can only write over newer data if the person
changed after its own read. That change is then visible to this check, because
it happened before the write that the check follows.
"""
import httpx

from ..config import HTTP_TIMEOUT_SUPABASE, SB_HEADERS, SUPABASE_REST
from . import match

MAX_ROUNDS = 4


async def _read(client: httpx.AsyncClient, ids: list[str], select: str) -> dict[str, dict]:
    r = await client.get(f"{SUPABASE_REST}/naukri_candidates", headers=SB_HEADERS, timeout=HTTP_TIMEOUT_SUPABASE,
                         params={"select": select, "id": f"in.({','.join(ids)})"})
    r.raise_for_status()
    return {str(row["id"]): row for row in r.json()}


async def settle(client: httpx.AsyncClient, rows: list[dict], results: list["match.RowResult"], fields: str) -> list["match.RowResult"]:
    """rows: the copies that were written; results: what came of them. Returns the final results, in the same order.
    Raises when the check itself could not be made: the caller must then keep its place and repeat the batch."""
    used = {str(r["id"]): r["updated_at"] for r in rows}
    final = {r.source_row_id: r for r in results}
    for turn in range(MAX_ROUNDS):
        ids = [i for i, r in final.items() if r.ok]
        now = await _read(client, ids, "id,updated_at") if ids else {}
        newer = [i for i in ids if i in now and now[i]["updated_at"] != used[i]]
        if not newer:
            break
        if turn == MAX_ROUNDS - 1:           # captured again and again: leave it to the scheduled retry
            for i in newer:
                final[i] = match.RowResult(source_row_id=i, ok=False, error="source_changed_repeatedly")
            break
        for i, row in (await _read(client, newer, fields)).items():
            again = await match.ingest_backfill_row(client, row)
            if again.ok and final[i].is_new:
                again.is_new, again.outcome = True, "created"
            final[i], used[i] = again, row["updated_at"]
    return [final[r.source_row_id] for r in results]
