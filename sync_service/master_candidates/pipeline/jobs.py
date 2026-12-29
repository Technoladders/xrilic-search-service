"""
sync_service/master_candidates/pipeline/jobs.py

Runs the jobs an admin starts from the Candidate Pipeline page, one at a time.

A job lives in public.pipeline_jobs, not in this process: after each batch
the position, counts and per-person results are saved in one request, which
also renews the lease and returns a pause or cancel an admin asked for. A
restarted service picks the job up where it was. Closing the browser changes
nothing.
"""
import asyncio
import logging
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, AsyncIterator, Awaitable, Callable

import httpx

from ..backfill.state import read_db_pressure
from ..backfill.throttle import Throttle, rate_limit_delay
from ..indexer import index_ids_detailed
from ..log_safety import safe_error
from . import config, documents, failures, reindex as search_copy
from .db import delete, insert, rpc, select
from .sync import mark, sync_rows

logger = logging.getLogger(__name__)

IST = timezone(timedelta(hours=5, minutes=30))    # no daylight saving, no tz database needed
WORKER_ID = uuid.uuid4().hex
BATCH_ATTEMPTS = 5
_last_tick: float | None = None


class Stop(Exception):
    """The job must end now. args[0] is the status to save (None: lease lost)."""


def loop_age_sec() -> float | None:
    return None if _last_tick is None else time.monotonic() - _last_tick


def limits(action: str | None = None) -> tuple[dict[str, int], dict[str, int]]:
    """(highest allowed values, starting values)"""
    if action in ("reindex", "switch_index"):
        return {"max_rows": 100_000_000, "batch_size": config.REINDEX_MAX_BATCH, "concurrency": 1,
                "rows_per_minute": config.REINDEX_MAX_PER_MINUTE}, config.REINDEX_DEFAULTS
    return {"max_rows": config.JOB_MAX_ROWS, "batch_size": config.JOB_MAX_BATCH,
            "concurrency": config.JOB_MAX_CONCURRENCY, "rows_per_minute": 6000}, config.JOB_DEFAULTS


def clean_settings(raw: dict[str, Any], action: str | None = None) -> dict[str, int]:
    """Server-side limits; whatever the browser sends."""
    caps, start = limits(action)
    return {k: max(1, min(int(raw.get(k) or start[k]), caps[k])) for k in caps}


# ── What one batch does. Each takes naukri_candidates ids. ─────────────────
async def _master_ids(client: httpx.AsyncClient, ids: list[str]) -> dict[str, str]:
    rows = await select(client, "candidate_source_links", {
        "select": "source_row_id,master_candidate_id", "source": "eq.portal_a", "source_row_id": f"in.({','.join(ids)})"})
    return {r["source_row_id"]: r["master_candidate_id"] for r in rows}


async def compare_with_index(client: httpx.AsyncClient, master_ids: list[str], *, save: bool = True) -> dict[str, str]:
    """master id -> missing | stale | available | undated | gone."""
    if not master_ids:
        return {}
    rows = await select(client, "master_candidates", {"select": "id,updated_at", "id": f"in.({','.join(master_ids)})"})
    updated = {r["id"]: r["updated_at"] for r in rows}
    docs = await documents.fetch(client, master_ids)
    states = {i: documents.state(docs.get(i), updated[i]) if i in updated else "gone" for i in master_ids}
    if save:
        gaps = [{"master_id": i, "kind": s} for i, s in states.items() if s in ("missing", "stale")]
        fine = [i for i, s in states.items() if s not in ("missing", "stale")]
        if gaps:
            await insert(client, "pipeline_index_gaps", gaps, upsert=True)
        if fine:
            await delete(client, "pipeline_index_gaps", {"master_id": f"in.({','.join(fine)})"})
    return states


async def _sync(client: httpx.AsyncClient, ids: list[str], job: dict) -> list[dict]:
    results = await sync_rows(client, [{"id": i} for i in ids], mode="backfill", method="pipeline_job",
                              concurrency=job["settings"]["concurrency"], dry_run=job["dry_run"])
    return [{**r, "outcome": {"freshness": "unchanged", "gone": "skipped"}.get(r["outcome"], r["outcome"])} for r in results]


async def _index(client: httpx.AsyncClient, ids: list[str], job: dict) -> list[dict]:
    masters = await _master_ids(client, ids)
    results = [{"id": i, "outcome": "skipped", "error": "not_in_master"} for i in ids if i not in masters]
    if job["dry_run"]:
        states = await compare_with_index(client, list(set(masters.values())), save=False)
        return results + [{"id": i, "outcome": {"missing": "created", "available": "unchanged"}.get(states[m], "updated")}
                          for i, m in masters.items()]
    indexed, failed, gone = await index_ids_detailed(client, list(set(masters.values())))
    await failures.record(client, "index", failed)
    settled = indexed + gone
    await failures.resolve(client, "index", settled)
    if settled:
        await delete(client, "pipeline_index_gaps", {"master_id": f"in.({','.join(settled)})"})
    await rpc(client, "pipeline_ledger_add", {"p_stage": "index", "p_mode": "backfill", "p_method": "pipeline_job",
                                              "p": {"rows": len(masters), "changed": len(indexed), "failed": len(failed)}})
    errors = {f["id"]: f["error"] for f in failed}
    return results + [{"id": i, "outcome": "failed" if m in errors else "updated", "error": errors.get(m)}
                      for i, m in masters.items()]


async def _verify(client: httpx.AsyncClient, ids: list[str], job: dict) -> list[dict]:
    masters = await _master_ids(client, ids)
    states = await compare_with_index(client, list(set(masters.values())), save=not job["dry_run"])
    return [{"id": i, "outcome": "skipped", "error": "not_in_master"} if i not in masters else
            {"id": i, "outcome": "unchanged" if states[masters[i]] == "available" else "updated",
             "error": None if states[masters[i]] == "available" else states[masters[i]]} for i in ids]


ROW_ACTIONS: dict[str, Callable[..., Awaitable[list[dict]]]] = {"sync": _sync, "index": _index, "verify": _verify}


async def _id_batches(client: httpx.AsyncClient, job: dict) -> AsyncIterator[tuple[list[str], Any]]:
    """(ids, position after them). Starts from the saved position."""
    target, size, pos = job["target"], job["settings"]["batch_size"], job["position"]
    if "ids" in target:
        for i in range(pos or 0, len(target["ids"]), size):
            yield target["ids"][i:i + size], min(i + size, len(target["ids"]))
        return
    while True:
        page = await rpc(client, "pipeline_list", {"f": target.get("filters") or {}, "p_ids_only": True,
                                                   "p_after": pos, "p_limit": size})
        if not page:
            return
        pos = {"v": page[-1]["v"], "id": page[-1]["id"]}
        yield [r["id"] for r in page], pos


# ── Running a job ──────────────────────────────────────────────────────────
class Runner:
    def __init__(self, client: httpx.AsyncClient, job: dict):
        self.client, self.job, self.throttle = client, job, Throttle()
        self.must_finish = False     # past the point where stopping would leave search incomplete

    async def save(self, position: Any, counts: dict[str, int], items: list[dict] | None = None, note: str | None = None) -> None:
        state = await rpc(self.client, "pipeline_job_progress", {
            "p_job": self.job["id"], "p_token": self.job["lease_token"], "p_position": position, "p_counts": counts,
            "p_items": items or [], "p_note": note})
        if state == "lost":
            raise Stop(None)
        if self.must_finish:
            return
        if state == "pausing":
            raise Stop("paused")
        if state == "cancelling":
            raise Stop("cancelled")

    async def breathe(self, seconds: float) -> None:
        """Wait in short steps, so a pause works at once and the lease stays alive."""
        while seconds > 0:
            await asyncio.sleep(min(seconds, 20))
            seconds -= 20
            if seconds > 0:
                await self.save(None, {})

    async def before_batch(self) -> None:
        while True:
            reason = self.throttle.database_pressure(await read_db_pressure(self.client))
            if reason and not self.must_finish:
                raise Stop("paused", f"paused by itself: {reason}")
            if not self.throttle.under_pressure:
                return
            await self.save(None, {}, note="waiting: the database is busy")
            await self.breathe(self.throttle.extra_delay)

    async def pace(self, rows: int, seconds: float, errors: int) -> None:
        reason = self.throttle.after_page(seconds=seconds, rows=rows, errors=errors, settings=1)
        if reason and not self.must_finish:
            raise Stop("paused", f"paused by itself: {reason}")
        await self.breathe(max(self.throttle.extra_delay, rate_limit_delay(rows, seconds, self.job["settings"]["rows_per_minute"])))

    async def reindex(self) -> str | None:
        return await search_copy.reindex(self)

    async def switch_index(self) -> str | None:
        return await search_copy.switch_index(self)

    async def rows(self) -> str | None:
        s, act = self.job["settings"], ROW_ACTIONS[self.job["action"]]
        left = s["max_rows"] - self.job["processed"]
        async for ids, position in _id_batches(self.client, self.job):
            if left <= 0:
                return f"stopped at the limit of {s['max_rows']} people; start again to continue"
            if len(ids) > left:
                ids = ids[:left]
            await self.before_batch()
            if not self.job["dry_run"]:
                await mark(self.client, "jobs", {"sync": "master"}.get(self.job["action"], self.job["action"]), ids, job=self.job["id"])
            started = time.monotonic()
            results = await self.attempt(lambda: act(self.client, ids, self.job))
            seconds = time.monotonic() - started
            counts = {"processed": len(ids)}
            for r in results:
                counts[r["outcome"]] = counts.get(r["outcome"], 0) + 1
            left -= len(ids)
            await self.save(position, counts, [{"id": r["id"], "outcome": r["outcome"], "error": r.get("error")} for r in results])
            await self.pace(len(ids), seconds, counts.get("failed", 0))
        return None

    async def find_unsynced(self) -> str | None:
        """Look for people whose master is absent or older, and queue them."""
        target, pos = self.job["target"], self.job["position"] or {}
        until = pos.get("until") or target.get("until") or datetime.now(timezone.utc).isoformat()
        after, after_id, found = pos.get("after") or target["since"], pos.get("after_id"), pos.get("found", 0)
        while True:
            await self.before_batch()
            page = await self.attempt(lambda: rpc(self.client, "pipeline_find_unsynced", {
                "p_after": after, "p_after_id": after_id, "p_until": until, "p_limit": 1000, "p_dry_run": self.job["dry_run"]}))
            if not page["seen"]:
                return f"{found} people are missing or outdated in master" + ("" if self.job["dry_run"] else " and were queued")
            after, after_id, found = page["after"], page["after_id"], found + page["missing"] + page["outdated"]
            await self.save({"after": after, "after_id": after_id, "until": until, "found": found},
                            {"processed": page["seen"], "created": page["missing"], "updated": page["outdated"],
                             "unchanged": page["seen"] - page["missing"] - page["outdated"]})
            await self.breathe(1)

    async def inventory(self) -> str | None:
        """Count all stored profiles by completeness, one slice of the table at a time."""
        pos = self.job["position"] or {"next": 0, "sum": {}}
        while True:
            await self.before_batch()
            part = await self.attempt(lambda: rpc(self.client, "pipeline_inventory_slice",
                                                  {"p_from": pos["next"], "p_pages": config.INVENTORY_PAGES}))
            nxt, pages = part.pop("next"), part.pop("pages")
            total = {k: pos["sum"].get(k, 0) + v for k, v in part.items()}
            pos = {"next": nxt, "sum": total}
            await self.save(pos, {"processed": part["profiles"]}, note=f"{min(100, round(nxt * 100 / max(pages, 1)))} % of the table read")
            if nxt >= pages:
                now = datetime.now(timezone.utc)
                await insert(self.client, "pipeline_snapshot", {"kind": "inventory", "taken_at": now.isoformat(),
                             "day": now.astimezone(IST).date().isoformat(), "payload": total})
                return f"{total['profiles']:,} profiles counted"
            await self.breathe(config.INVENTORY_PAUSE_SEC)

    async def attempt(self, call: Callable[[], Awaitable[Any]]) -> Any:
        """A batch may be repeated safely, so a short outage does not end a job."""
        for n in range(1, BATCH_ATTEMPTS + 1):
            try:
                return await call()
            except httpx.HTTPError as e:
                if n == BATCH_ATTEMPTS:
                    raise
                await self.save(None, {}, note=f"waiting to try again ({n}): {safe_error(e)}")
                await self.breathe(min(15 * 2 ** (n - 1), 120))

    async def run(self) -> None:
        job, error = self.job, None
        logger.info(f"[mc-jobs] {job['action']} {job['id']} started at {job['processed']} processed")
        try:
            action = self.rows if job["action"] in ROW_ACTIONS else getattr(self, job["action"])
            status, note = "completed", await action()
        except Stop as s:
            if s.args[0] is None:
                logger.warning(f"[mc-jobs] {job['id']}: another worker took over")
                return
            status, note = s.args[0], (s.args[1] if len(s.args) > 1 else None)
        except Exception as e:
            status, note, error = "failed", "stopped after repeated errors; resume continues from here", safe_error(e)
            logger.exception(f"[mc-jobs] {job['id']} failed: {error}")
        await rpc(self.client, "pipeline_job_finish", {"p_job": job["id"], "p_token": job["lease_token"], "p_status": status,
                                                       "p_note": note, "p_error": error})
        logger.info(f"[mc-jobs] {job['id']} {status}")


NIGHTLY_ACTOR = "00000000-0000-0000-0000-000000000000"


async def _nightly(client: httpx.AsyncClient, done_day: str | None) -> str | None:
    now = datetime.now(IST)
    today = now.date().isoformat()
    if not config.NIGHTLY_ENABLED or done_day == today or now.hour != config.NIGHTLY_HOUR:
        return done_day
    await rpc(client, "pipeline_daily_maintenance")
    # The key makes this once a day, however often the service restarts.
    await rpc(client, "pipeline_job_create", {
        "p_action": "inventory", "p_target": {}, "p_settings": config.JOB_DEFAULTS, "p_dry_run": False, "p_actor": NIGHTLY_ACTOR,
        "p_actor_name": "Nightly schedule", "p_key": f"inventory-{today}", "p_estimated": None})
    return today


async def run_jobs_loop() -> None:
    global _last_tick
    logger.info("[mc-jobs] job worker started")
    errors, nightly_day = 0, None
    async with httpx.AsyncClient() as client:
        while True:
            _last_tick = time.monotonic()
            delay: float = config.JOBS_IDLE_SEC
            try:
                nightly_day = await _nightly(client, nightly_day)
                job = await rpc(client, "pipeline_job_claim", {"p_worker": WORKER_ID})
                if job:
                    await Runner(client, job).run()
                    delay = 0
                errors = 0
            except Exception as e:
                errors += 1
                delay = min(15 * 2 ** min(errors - 1, 5), 300)
                logger.error(f"[mc-jobs] cycle failed ({errors}): {safe_error(e)}")
            await asyncio.sleep(delay)
