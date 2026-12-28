"""
sync_service/master_candidates/pipeline/sync.py

Moves captured people into master_candidates.

  sync_rows()     - the one way any part of the pipeline does it (live worker, jobs)
  run_sync_loop() - the worker: new captures first, then retries, then history

The current source row is always read again, never a stored copy, so older
data cannot replace newer. A crash repeats at most one batch, which is safe:
matching and merging are idempotent (see backfill/match.py).
"""
import asyncio
import logging
import time

import httpx

from ..backfill import match
from ..backfill.fresh import settle
from ..backfill.state import read_db_pressure
from ..backfill.throttle import Throttle, rate_limit_delay
from ..backfill.worker import SELECT_FIELDS
from ..log_safety import safe_error
from . import config, failures
from .db import rpc, select

logger = logging.getLogger(__name__)

RETRY_EVERY_SEC = 300
SYSTEM_ACTOR = "00000000-0000-0000-0000-000000000000"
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


async def sync_rows(client: httpx.AsyncClient, claims: list[dict], *, mode: str, method: str = "pipeline_sync",
                    concurrency: int = 1, dry_run: bool = False) -> list[dict]:
    """claims: [{"id", "queued_at"?}]. Returns [{"id", "outcome", "error"?, "master_id"?}].

    Outcomes: created, updated, freshness, unchanged, gone (source row deleted), failed."""
    if not claims:
        return []
    ids = [c["id"] for c in claims]
    rows = {str(r["id"]): r for r in await select(client, "naukri_candidates", {
        "select": SELECT_FIELDS, "id": f"in.({','.join(ids)})"})}
    results: list[dict] = [{"id": i, "outcome": "gone"} for i in ids if i not in rows]
    todo = [rows[i] for i in ids if i in rows]
    done: list[match.RowResult] = []
    for i in range(0, len(todo), max(1, concurrency)):
        done += await asyncio.gather(*(match.ingest_backfill_row(client, row, dry_run=dry_run)
                                       for row in todo[i:i + max(1, concurrency)]))
    if not dry_run:
        done = await settle(client, todo, done, SELECT_FIELDS)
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
    await rpc(client, "pipeline_sync_done", {"p_mode": mode, "p_method": method, "p_rows": [
        {"id": r["id"], "outcome": r["outcome"], "queued_at": queued.get(r["id"])} for r in results]})
    return results


async def pause_history(client: httpx.AsyncClient, reason: str) -> None:
    """Off until an admin switches it on again; the reason is in the audit list."""
    logger.warning(f"[mc-sync] history paused by itself: {reason}")
    await rpc(client, "pipeline_set_switch", {"p_process": "sync_history", "p_on": False, "p_actor": SYSTEM_ACTOR,
                                              "p_actor_name": f"Paused by itself: {reason}"})


class Lanes:
    """What the worker does next: newly captured people, then failed ones that are due, then history."""

    def __init__(self) -> None:
        self.live, self.history = Throttle(), Throttle()
        self.next_retry = self.history_after = 0.0

    async def cycle(self, client: httpx.AsyncClient) -> float:
        """One batch. Returns how long to wait before the next look."""
        now = time.monotonic()
        batch = config.HISTORY_BATCH if config.HISTORY_ENABLED and now >= self.history_after else 0
        claim = await rpc(client, "pipeline_sync_claim", {"p_limit": 100, "p_history_limit": batch})
        rows, kind = claim["rows"], claim["kind"]
        if claim["state"] == "running" and not (rows and kind == "live") and now >= self.next_retry:
            self.next_retry = now + RETRY_EVERY_SEC
            if due := await failures.due(client, "master", 50):
                rows, kind = [{"id": i} for i in due], "retry"
                await mark(client, "sync", "master", due)
        if not rows:
            return config.SYNC_IDLE_SEC
        throttle = self.history if kind == "history" else self.live
        reason = throttle.database_pressure(await read_db_pressure(client))
        if throttle.under_pressure:
            await mark(client, "sync", "master", [])          # waiting, not processing
            if kind == "history":
                self.history_after = time.monotonic() + throttle.extra_delay
                if reason:
                    await pause_history(client, reason)
                return min(throttle.extra_delay, config.SYNC_IDLE_SEC)
            return throttle.extra_delay                       # live work slows down but never pauses: nobody would notice
        started = time.monotonic()
        results = await sync_rows(client, rows, mode="backfill" if kind == "history" else "live",
                                  method={"live": "pipeline_sync"}.get(kind, kind),
                                  concurrency=1 if kind == "history" else config.SYNC_CONCURRENCY)
        seconds = time.monotonic() - started
        failed = sum(r["outcome"] == "failed" for r in results)
        reason = throttle.after_page(seconds=seconds, rows=len(rows), errors=failed, settings=kind)
        logger.info(f"[mc-sync] {kind}: {len(rows)} people in {seconds:.1f}s, {failed} failed")
        if kind == "history":
            speed = min(claim.get("rows_per_minute") or config.HISTORY_MAX_PER_MINUTE, config.HISTORY_MAX_PER_MINUTE)
            wait = max(throttle.extra_delay, rate_limit_delay(len(rows), seconds, speed))
            self.history_after = time.monotonic() + wait
            if reason:
                await pause_history(client, reason)
            return min(wait, config.SYNC_IDLE_SEC)            # a new capture need not wait for history's speed limit
        if reason:
            logger.warning(f"[mc-sync] slowing down: {reason}")
            return ERROR_MAX_SLEEP_SEC
        return max(throttle.extra_delay, rate_limit_delay(len(rows), seconds, config.SYNC_ROWS_PER_MINUTE))


async def run_sync_loop() -> None:
    global _last_tick
    logger.info("[mc-sync] live sync loop started")
    lanes, errors = Lanes(), 0
    async with httpx.AsyncClient() as client:
        while True:
            _last_tick = time.monotonic()
            try:
                delay = await lanes.cycle(client)
                errors = 0
            except Exception as e:
                errors += 1
                delay = min(ERROR_SLEEP_SEC * 2 ** min(errors - 1, 8), ERROR_MAX_SLEEP_SEC)
                logger.error(f"[mc-sync] cycle failed ({errors}): {safe_error(e)}")
            await asyncio.sleep(delay)
