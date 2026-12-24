"""
sync_service/master_candidates/pipeline/sync.py

Moves captured people into master_candidates.

  sync_rows()     - the one way any part of the pipeline does it (live worker, jobs)
  run_sync_loop() - live worker: works off pipeline_sync_queue, oldest first

The current source row is always read again, never a stored copy, so older
data cannot replace newer. A crash repeats at most one batch, which is safe:
matching and merging are idempotent (see backfill/match.py).
"""
import asyncio
import logging
import time

import httpx

from ..backfill import match
from ..backfill.state import read_db_pressure
from ..backfill.throttle import Throttle, rate_limit_delay
from ..backfill.worker import SELECT_FIELDS
from ..log_safety import safe_error
from . import config, failures
from .db import rpc, select

logger = logging.getLogger(__name__)

RETRY_EVERY_SEC = 300
ERROR_SLEEP_SEC, ERROR_MAX_SLEEP_SEC = 15, 300
_last_tick: float | None = None


def loop_age_sec() -> float | None:
    return None if _last_tick is None else time.monotonic() - _last_tick


async def mark(client: httpx.AsyncClient, worker: str, stage: str, ids: list[str], *, kind: str = "person", job: str | None = None) -> None:
    """Record who is being worked on. Only for display, so a failure never stops the work."""
    try:
        await rpc(client, "pipeline_work", {"p_worker": worker, "p_stage": stage, "p_kind": kind, "p_ids": ids, "p_job": job})
    except Exception as e:
        logger.info(f"[{worker}] current work not recorded: {safe_error(e)}")


async def sync_rows(client: httpx.AsyncClient, claims: list[dict], *, mode: str, concurrency: int = 1,
                    dry_run: bool = False) -> list[dict]:
    """claims: [{"id", "queued_at"?}]. Returns [{"id", "outcome", "error"?, "master_id"?}].

    Outcomes: created, updated, freshness, unchanged, gone (source row deleted), failed."""
    if not claims:
        return []
    ids = [c["id"] for c in claims]
    rows = {str(r["id"]): r for r in await select(client, "naukri_candidates", {
        "select": SELECT_FIELDS, "id": f"in.({','.join(ids)})"})}
    results: list[dict] = [{"id": i, "outcome": "gone"} for i in ids if i not in rows]
    todo = [rows[i] for i in ids if i in rows]
    for i in range(0, len(todo), max(1, concurrency)):
        done = await asyncio.gather(*(match.ingest_backfill_row(client, row, dry_run=dry_run)
                                      for row in todo[i:i + max(1, concurrency)]))
        for r in done:
            outcome = "failed" if not r.ok else ("created" if r.is_new else r.outcome or "updated")
            results.append({"id": r.source_row_id, "outcome": outcome, "error": r.error, "master_id": r.master_candidate_id})
    if dry_run:
        return results
    # Stored before the queue row goes away: if this raises, the batch stays queued.
    await failures.record(client, "master", [
        {"id": r["id"], "error": r["error"], "permanent": r["error"] == "missing_encrypted_username"}
        for r in results if r["outcome"] == "failed"])
    queued = {c["id"]: c.get("queued_at") for c in claims}
    await rpc(client, "pipeline_sync_done", {"p_mode": mode, "p_rows": [
        {"id": r["id"], "outcome": r["outcome"], "queued_at": queued.get(r["id"])} for r in results]})
    return results


async def run_sync_loop() -> None:
    global _last_tick
    logger.info("[mc-sync] live sync loop started")
    throttle, errors, next_retry = Throttle(), 0, 0.0
    async with httpx.AsyncClient() as client:
        while True:
            _last_tick = time.monotonic()
            delay: float = config.SYNC_IDLE_SEC
            try:
                claim = await rpc(client, "pipeline_sync_claim", {"p_limit": 100})
                rows = claim["rows"]
                if claim["state"] == "running" and not rows and time.monotonic() >= next_retry:
                    next_retry = time.monotonic() + RETRY_EVERY_SEC
                    rows = [{"id": i} for i in await failures.due(client, "master", 50)]
                    await mark(client, "sync", "master", [r["id"] for r in rows])
                if rows:
                    # Live work slows down under pressure but never pauses itself:
                    # nobody would notice, and the queue simply waits.
                    throttle.database_pressure(await read_db_pressure(client))
                    if throttle.under_pressure:
                        await mark(client, "sync", "master", [])      # waiting, not processing
                        await asyncio.sleep(throttle.extra_delay)
                        continue
                    started = time.monotonic()
                    results = await sync_rows(client, rows, mode="live", concurrency=config.SYNC_CONCURRENCY)
                    seconds = time.monotonic() - started
                    failed = sum(r["outcome"] == "failed" for r in results)
                    reason = throttle.after_page(seconds=seconds, rows=len(rows), errors=failed, settings=config.SYNC_CONCURRENCY)
                    logger.info(f"[mc-sync] {len(rows)} people in {seconds:.1f}s, {failed} failed")
                    delay = max(throttle.extra_delay, rate_limit_delay(len(rows), seconds, config.SYNC_ROWS_PER_MINUTE))
                    if reason:
                        logger.warning(f"[mc-sync] slowing down: {reason}")
                        delay = ERROR_MAX_SLEEP_SEC
                errors = 0
            except Exception as e:
                errors += 1
                delay = min(ERROR_SLEEP_SEC * 2 ** min(errors - 1, 8), ERROR_MAX_SLEEP_SEC)
                logger.error(f"[mc-sync] cycle failed ({errors}): {safe_error(e)}")
            await asyncio.sleep(delay)
