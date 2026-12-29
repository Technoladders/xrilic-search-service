"""
sync_service/master_candidates/backfill/worker.py

Background job orchestration for the portal_a backfill: page fetch over
naukri_candidates via a composite (updated_at, id) cursor (plain PostgREST,
no RPC), chunked concurrent processing via match.ingest_backfill_row(),
cursor persistence after every chunk, and the single-claimant / never-
gives-up-on-transient-errors resumability design.

Two independent async loops live here, both started once from main.py's
lifespan and left running for the life of the process:
  - run_backfill_loop(): the actual job. A `while True` that only exits
    when desired_state leaves "running" (explicit /pause or /stop, or
    genuine completion) -- never on a transient error, which is instead
    logged and retried after a short sleep.
  - claim_watchdog(): a persistent retry loop, NOT a one-shot boot check.
    If this instance starts (or is already running) while another
    instance's heartbeat is still fresh, it keeps checking every tick
    rather than giving up -- so if that peer crashes, this instance picks
    the job up automatically without needing a restart.

Dry-run (run_dry_run) is intentionally NOT part of this state machine at
all: it never touches _current_task/_stop_event/the control row's cursor,
runs synchronously within one call, and is safe to invoke at any time
regardless of whether a real job is running.
"""

import asyncio
import logging
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Optional

import httpx

from ..config import SB_HEADERS, SUPABASE_REST, HTTP_TIMEOUT_SUPABASE
from ..log_safety import safe_error
from ..pipeline import failures
from . import config, match
from . import state
from .config import (
    DEFAULT_BATCH_SIZE, DEFAULT_CONCURRENCY, DEFAULT_MAX_ROWS, DEFAULT_ROWS_PER_MINUTE,
    CLAIM_WATCHDOG_INTERVAL_SEC, CYCLE_ERROR_SLEEP_SEC, CYCLE_ERROR_MAX_SLEEP_SEC, CYCLE_ERROR_LIMIT,
    DEFAULT_DRY_RUN_PAGES, AUTO_RESUME, CHECKPOINT_ROWS, CHECKPOINT_SECONDS,
)
from .throttle import Throttle, rate_limit_delay
from .fresh import settle

logger = logging.getLogger(__name__)

_INSTANCE_ID = uuid.uuid4().hex

_current_task: Optional[asyncio.Task] = None
_watchdog_task: Optional[asyncio.Task] = None
_stop_event = asyncio.Event()

# naukri_candidates columns mapping.map_row() actually reads, plus id/
# updated_at -- deliberately an explicit include-list rather than select=*,
# so the heavy HTML/raw-json blob columns (raw_search_row_html,
# raw_profile_html, attached_resume_html, raw_json) are never fetched,
# without needing this service's full naukri_candidates schema to exclude
# them by name.
SELECT_FIELDS = (
    "id,updated_at,email,phone,about,work_summary,exp_total_months,"
    "key_skills_array,key_skills_from_html,functional_area,email_verified,phone_verified,it_skills,"
    "encrypted_username,sid,parent_sid,naukri_user_id,naukri_res_id,name,"
    "curr_designation,photo_url,current_location,industry,curr_organization,"
    "historical_employment,education,education_summary,certifications_array,"
    "certifications,projects,languages_known,languages,may_also_know_skills,"
    "current_ctc_lacs,expected_ctc_lacs,current_ctc_display,notice_period_display,"
    "experience_display,preferred_locations_array,role,cv_download_url,"
    "resume_file_url,resume_last_updated,gender,dob,marital_status,category,"
    "disability,desired_job_type,employment_status_pref,work_auth_countries,"
    "has_full_profile,search_batch_at,localdb_profile_at,resdex_profile_at,"
    "captured_at,naukri_active_date,captured_from,first_captured_via,"
    "last_captured_via,capture_count,rec_id,sid_group_id,ldb_freshness"
)


@dataclass
class RunState:
    batch_number: int = 0
    rows_attempted: int = 0
    rows_inserted: int = 0
    rows_merged: int = 0
    errors_count: int = 0
    # Merges that changed nothing. In shadow mode they were still written.
    rows_unchanged: int = 0
    extra_delay_sec: float = 0
    last_batch_at: Optional[str] = None


_run_state = RunState()


def is_running() -> bool:
    return _current_task is not None and not _current_task.done()


def _chunked(items: list, size: int):
    step = max(1, size)
    for i in range(0, len(items), step):
        yield items[i:i + step]


async def fetch_page(client: httpx.AsyncClient, after_ts: Optional[str],
                      after_id: Optional[str], limit: int) -> list[dict]:
    """Composite (updated_at, id) cursor page fetch -- same pattern
    main.py::run_full_reindex already uses for hr_talent_pool, chosen
    specifically because this codebase already fixed the bug class a
    single `gt` cursor is prone to (bulk-imported rows sharing identical
    timestamps skipping past a naive cursor).

    Production incident (Aug 2026): the OR tiebreak below --
    `or=(updated_at.gt.X,and(updated_at.eq.X,id.gt.Y))` -- is not sargable
    as a single expression, so Postgres's planner used the updated_at
    index only for scan direction and had to filter every row it visited
    to evaluate the OR. Once the cursor landed inside a large
    same-timestamp cluster this cost 42-116s (EXPLAIN ANALYZE showed
    hundreds of thousands of "Rows Removed by Filter"). The `updated_at`
    top-level filter added below is redundant with the OR -- the OR
    already implies updated_at >= after_ts in every case, so it changes
    which rows match not at all -- but a plain `gte` clause IS sargable,
    and PostgREST ANDs top-level filters with `or=(...)` automatically, so
    this gives the planner an Index Cond to push down while the OR is left
    to filter only the much smaller row set the index scan already
    narrowed to. Confirmed in production: the equivalent predicate (tested
    there as a literal `WHERE (updated_at, id) > (X, Y)` row comparison,
    which PostgREST's filter grammar has no way to express directly and
    which would otherwise require an RPC) dropped this same query from
    tens of seconds to ~54ms. See test_backfill_worker.py for the boundary
    cases this must preserve exactly."""
    params: dict[str, str] = {
        "select": SELECT_FIELDS,
        "order": "updated_at.asc,id.asc",
        "limit": str(limit),
    }
    if after_ts is not None:
        if after_id is not None:
            params["updated_at"] = f"gte.{after_ts}"
            params["or"] = f"(updated_at.gt.{after_ts},and(updated_at.eq.{after_ts},id.gt.{after_id}))"
        else:
            params["updated_at"] = f"gt.{after_ts}"
    r = await client.get(f"{SUPABASE_REST}/naukri_candidates", params=params,
                          headers=SB_HEADERS, timeout=HTTP_TIMEOUT_SUPABASE)
    r.raise_for_status()
    return r.json()


def _start_task() -> None:
    # TEMPORARY DIAGNOSTIC LOGGING -- to be removed once the worker
    # lifecycle issue is root-caused. Traces every step of task creation
    # and reports the task's final outcome (normal return / cancelled /
    # exception) via add_done_callback, since an exception on a task
    # nobody ever awaits is otherwise only reported by asyncio's own
    # generic "Task exception was never retrieved" handler, which does
    # NOT contain "mc-backfill" and is easy to miss when grepping for it.
    global _current_task
    logger.warning("[mc-backfill] _start_task: entered, about to call asyncio.create_task(run_backfill_loop())")
    task = asyncio.create_task(run_backfill_loop())
    logger.warning(
        f"[mc-backfill] _start_task: asyncio.create_task returned, "
        f"task_id={id(task)} done={task.done()} cancelled={task.cancelled()}"
    )

    def _on_done(t: asyncio.Task) -> None:
        if t.cancelled():
            logger.warning(f"[mc-backfill] run_backfill_loop task_id={id(t)} was CANCELLED")
            return
        exc = t.exception()
        if exc is not None:
            logger.error(
                f"[mc-backfill] run_backfill_loop task_id={id(t)} finished WITH EXCEPTION: "
                f"{safe_error(exc)}",
                exc_info=exc,
            )
        else:
            logger.warning(f"[mc-backfill] run_backfill_loop task_id={id(t)} finished normally (function returned)")

    task.add_done_callback(_on_done)
    _current_task = task
    logger.warning(
        f"[mc-backfill] _start_task: _current_task assigned, "
        f"task_id={id(_current_task)} done={_current_task.done()} cancelled={_current_task.cancelled()}"
    )


# ─────────────────────────────────────────────────────────────────────────────
# The real, stateful job
# ─────────────────────────────────────────────────────────────────────────────
async def _wait(seconds: float) -> None:
    """Sleep, but wake at once when a pause or stop is requested."""
    if seconds > 0:
        try:
            await asyncio.wait_for(_stop_event.wait(), timeout=seconds)
        except asyncio.TimeoutError:
            pass


async def _settle(client: httpx.AsyncClient, written: list[tuple[dict, "match.RowResult"]]) -> None:
    """Write again whoever was captured meanwhile, so an older copy is never the last one."""
    if not written:
        return
    rows, before = [w[0] for w in written], [w[1] for w in written]
    after = await settle(client, rows, before, SELECT_FIELDS)
    bad = [a for b, a in zip(before, after) if b.ok and not a.ok]
    if bad:
        await failures.record(client, "master", [{"id": r.source_row_id, "error": r.error} for r in bad])


async def run_backfill_loop() -> None:
    # TEMPORARY DIAGNOSTIC: unmistakable entry marker, logged before
    # anything else in this function (including the `global` binding),
    # so we can conclusively tell whether this coroutine ever starts
    # executing at all once asyncio.create_task() has scheduled it.
    logger.warning(f"[mc-backfill] run_backfill_loop: ENTERED (instance={_INSTANCE_ID})")
    global _run_state
    _run_state = RunState()
    _stop_event.clear()
    logger.info(f"[mc-backfill] loop starting (instance={_INSTANCE_ID})")
    throttle = Throttle()
    session_rows: Optional[int] = None   # rows since Start; kept in the control row when it has the column
    cycle_errors = 0

    async with httpx.AsyncClient() as client:
        while True:
            progress_id: Optional[str] = None
            try:
                ctrl = await state.read_control(client)
                if not ctrl or not ctrl.should_run:
                    logger.info("[mc-backfill] desired_state left 'running' -- loop exiting")
                    return

                if ctrl.has_limits:
                    session_rows = ctrl.session_rows
                elif session_rows is None:
                    session_rows = 0
                if ctrl.max_rows and session_rows >= ctrl.max_rows:
                    await state.mark_paused(client, f"row limit reached: {session_rows} rows")
                    logger.info(f"[mc-backfill] row limit of {ctrl.max_rows} reached -- paused")
                    return

                pause_reason = throttle.database_pressure(await state.read_db_pressure(client))
                _run_state.extra_delay_sec = throttle.extra_delay
                if pause_reason:
                    await state.mark_paused(client, f"paused automatically: {pause_reason}")
                    logger.warning(f"[mc-backfill] paused automatically: {pause_reason}")
                    return
                if throttle.under_pressure:   # wait for the database, do not add to it
                    await state.heartbeat(client, _INSTANCE_ID)
                    await _wait(throttle.extra_delay)
                    continue

                page_started = time.monotonic()
                limit = min(ctrl.batch_size, ctrl.max_rows - session_rows) if ctrl.max_rows else ctrl.batch_size
                page = await fetch_page(client, ctrl.cursor_updated_at, ctrl.cursor_id, limit)
                if not page:
                    await state.mark_completed(client)
                    logger.info("[mc-backfill] reached end of table -- marking completed")
                    return

                _run_state.batch_number += 1
                batch_number = _run_state.batch_number
                progress_id = await state.start_batch_progress_row(client, batch_number)

                batch_attempted = batch_inserted = batch_merged = batch_errors = batch_unchanged = 0
                last_row_id: Optional[str] = None
                stopped_mid_page = False
                rows_seen, rows_saved, saved_at = 0, 0, time.monotonic()
                unsettled: list[tuple[dict, match.RowResult]] = []     # written, not yet compared with newer captures

                for chunk in _chunked(page, ctrl.concurrency):
                    if _stop_event.is_set():
                        stopped_mid_page = True
                        break

                    results: list[match.RowResult] = await asyncio.gather(
                        *(match.ingest_backfill_row(client, row) for row in chunk))

                    ok_new = sum(1 for r in results if r.ok and r.is_new)
                    ok_merged = sum(1 for r in results if r.ok and not r.is_new)
                    failed = [r for r in results if not r.ok]

                    batch_attempted += len(results)
                    batch_inserted += ok_new
                    batch_merged += ok_merged
                    batch_errors += len(failed)
                    unchanged = sum(1 for r in results if r.outcome == "unchanged")
                    batch_unchanged += unchanged
                    session_rows += len(results)

                    if failed:
                        await state.write_error_rows(
                            client, progress_id,
                            [{"source_row_id": r.source_row_id, "error": r.error} for r in failed])
                        try:   # the list the pipeline page shows and retries from
                            await failures.record(client, "master", [
                                {"id": r.source_row_id, "error": r.error,
                                 "permanent": r.error == "missing_encrypted_username"} for r in failed])
                        except Exception as e:   # already stored above, so nothing is lost
                            logger.warning(f"[mc-backfill] failure list not updated: {safe_error(e)}")

                    last_row = chunk[-1]
                    after_ts = last_row.get("updated_at")
                    after_id = str(last_row.get("id"))
                    last_row_id = after_id
                    # Rows after the saved position are simply done again after a
                    # crash (that is safe), so not every row needs its own write.
                    rows_seen += len(chunk)
                    unsettled += zip(chunk, results)
                    if (rows_seen - rows_saved >= CHECKPOINT_ROWS or rows_seen == len(page)
                            or time.monotonic() - saved_at >= CHECKPOINT_SECONDS or _stop_event.is_set()):
                        await _settle(client, unsettled)
                        unsettled = []
                        await state.advance_cursor(client, after_ts, after_id, batch_number,
                                                   instance_id=_INSTANCE_ID,
                                                   session_rows=session_rows if ctrl.has_limits else None)
                        rows_saved, saved_at = rows_seen, time.monotonic()

                    _run_state.rows_attempted += len(results)
                    _run_state.rows_inserted += ok_new
                    _run_state.rows_merged += ok_merged
                    _run_state.errors_count += len(failed)
                    _run_state.rows_unchanged += unchanged
                    _run_state.last_batch_at = datetime.now(timezone.utc).isoformat()

                    if _stop_event.is_set():
                        stopped_mid_page = True
                        break

                await state.finish_batch_progress_row(
                    client, progress_id,
                    rows_attempted=batch_attempted, rows_inserted=batch_inserted,
                    rows_merged=batch_merged, errors_count=batch_errors,
                    rows_skipped=batch_unchanged if config.SKIP_UNCHANGED == "on" else 0,
                    last_source_row_id=last_row_id, status="completed")

                if stopped_mid_page:
                    await _settle(client, unsettled)
                    logger.info("[mc-backfill] pause/stop requested -- loop exiting")
                    return

                cycle_errors = 0
                seconds = time.monotonic() - page_started
                logger.info(f"[mc-backfill] page done: rows={batch_attempted} new={batch_inserted} merged={batch_merged} "
                            f"unchanged={batch_unchanged} ({config.SKIP_UNCHANGED}) errors={batch_errors} seconds={seconds:.1f}")
                pause_reason = throttle.after_page(
                    seconds=seconds, rows=batch_attempted, errors=batch_errors,
                    settings=(ctrl.batch_size, ctrl.concurrency))
                _run_state.extra_delay_sec = throttle.extra_delay
                if pause_reason:
                    await state.mark_paused(client, f"paused automatically: {pause_reason}")
                    logger.warning(f"[mc-backfill] paused automatically: {pause_reason}")
                    return
                await _wait(max(throttle.extra_delay,
                                rate_limit_delay(batch_attempted, seconds, ctrl.rows_per_minute)))

            except Exception as e:
                cycle_errors += 1
                logger.exception(f"[mc-backfill] cycle error {cycle_errors}: {type(e).__name__}")
                if progress_id is not None:
                    try:
                        await state.finish_batch_progress_row(
                            client, progress_id, rows_attempted=0, rows_inserted=0,
                            rows_merged=0, errors_count=0, last_source_row_id=None, status="failed")
                    except Exception:
                        logger.warning("[mc-backfill] failed to finalize crashed batch's progress row")
                # A short outage must not halt the job, an endless one must
                # not be hammered: back off, then pause. If the pause cannot
                # be saved (database still down) the loop simply tries again.
                try:
                    if cycle_errors >= CYCLE_ERROR_LIMIT:
                        await state.mark_paused(
                            client, f"paused automatically: {cycle_errors} errors in a row, last {safe_error(e)}")
                        return
                    await state.record_transient_error(client, safe_error(e))
                except Exception:
                    logger.warning("[mc-backfill] failed to record transient error note")
                await asyncio.sleep(min(CYCLE_ERROR_SLEEP_SEC * 2 ** (cycle_errors - 1), CYCLE_ERROR_MAX_SLEEP_SEC))
                continue


# ─────────────────────────────────────────────────────────────────────────────
# Single-claimant watchdog -- persistent, not a one-shot boot check
# ─────────────────────────────────────────────────────────────────────────────
async def claim_watchdog() -> None:
    """Runs for the life of the process. AUTO_RESUME=false (an emergency
    ops override, not the expected operating mode) disables the automatic
    claim attempt entirely -- desired_state may say "running" after a
    restart, but nothing here will act on it; an explicit POST /start is
    then required. AUTO_RESUME=true (the default) is what makes a running
    backfill survive a container restart and keep going until it actually
    finishes or a superadmin explicitly pauses/stops it."""
    if not config.ENABLED:
        logger.warning("[mc-backfill] DISABLED via MC_BACKFILL_ENABLED=false")
        return
    logger.info(f"[mc-backfill] claim watchdog starting (instance={_INSTANCE_ID}, auto_resume={AUTO_RESUME})")
    async with httpx.AsyncClient() as client:
        try:
            await state.ensure_control_row(client)
        except Exception as e:
            logger.warning(f"[mc-backfill] ensure_control_row failed: {type(e).__name__}")
        while True:
            try:
                if AUTO_RESUME and not is_running():
                    ctrl = await state.read_control(client)
                    if ctrl and ctrl.should_run:
                        claimed = await state.try_claim(client, _INSTANCE_ID)
                        # TEMPORARY DIAGNOSTIC: this line was previously
                        # missing entirely -- a string of failed claims
                        # produced zero log output, indistinguishable from
                        # the watchdog not ticking at all.
                        logger.warning(f"[mc-backfill] claim_watchdog tick: try_claim returned {claimed}")
                        if claimed:
                            logger.warning("[mc-backfill] claim_watchdog: claim succeeded, calling _start_task()")
                            _start_task()
                            logger.warning(f"[mc-backfill] claim_watchdog: _start_task() call returned (instance={_INSTANCE_ID})")
                        # else: someone else's heartbeat is still fresh this
                        # tick -- do nothing and retry next tick, this is a
                        # loop, not a one-time attempt.
            except Exception as e:
                logger.exception(f"[mc-backfill] claim watchdog tick failed: {type(e).__name__}")
            await asyncio.sleep(CLAIM_WATCHDOG_INTERVAL_SEC)


def start_watchdog() -> None:
    global _watchdog_task
    if _watchdog_task is None or _watchdog_task.done():
        _watchdog_task = asyncio.create_task(claim_watchdog())


def cancel_all() -> None:
    """Called from main.py's lifespan shutdown."""
    if _watchdog_task is not None:
        _watchdog_task.cancel()
    if _current_task is not None:
        _current_task.cancel()


# ─────────────────────────────────────────────────────────────────────────────
# Public entry points for api.py
# ─────────────────────────────────────────────────────────────────────────────
async def start(client: httpx.AsyncClient, batch_size: Optional[int] = None,
                 concurrency: Optional[int] = None, max_rows: Optional[int] = None,
                 rows_per_minute: Optional[int] = None) -> dict[str, Any]:
    """Every start, also after a pause, grants a new allowance of max_rows."""
    if not config.ENABLED:
        return {"ok": False, "disabled": True}
    if is_running():
        return {"ok": False, "already_running": True}
    ctrl = await state.read_control(client)
    resuming = bool(ctrl and ctrl.desired_state == "paused")
    if ctrl and ctrl.has_limits:
        limits = {"session_rows": 0,
                  "max_rows": DEFAULT_MAX_ROWS if max_rows is None else max_rows,
                  "rows_per_minute": DEFAULT_ROWS_PER_MINUTE if rows_per_minute is None else rows_per_minute}
    elif max_rows is not None or rows_per_minute is not None:
        return {"ok": False, "limits_unavailable": True}   # never ignore a limit someone asked for
    else:
        limits = None
    await state.mark_running(client, batch_size=batch_size, concurrency=concurrency,
                              fresh_session=not resuming, limits=limits)
    claimed = await state.try_claim(client, _INSTANCE_ID)
    # TEMPORARY DIAGNOSTIC LOGGING
    logger.warning(f"[mc-backfill] worker.start(): try_claim returned {claimed}")
    if claimed:
        logger.warning("[mc-backfill] worker.start(): claim succeeded, calling _start_task()")
        _start_task()
        logger.warning("[mc-backfill] worker.start(): _start_task() call returned")
    # If not claimed, some other instance's heartbeat is fresh -- that
    # instance's own worker (or its watchdog) is already running the job;
    # nothing more to do here.
    return {"ok": True, "already_running": False, "resumed": resuming, "claimed_here": claimed}


async def request_pause(client: httpx.AsyncClient) -> None:
    _stop_event.set()
    await state.mark_paused(client)


async def request_stop(client: httpx.AsyncClient) -> None:
    _stop_event.set()
    await state.mark_stopped(client)


async def get_status(client: httpx.AsyncClient) -> dict[str, Any]:
    ctrl = await state.read_control(client)
    running_here = is_running()
    return {
        "desired_state": ctrl.desired_state if ctrl else "stopped",
        "is_this_process_running": running_here,
        "last_run_status": ctrl.last_run_status if ctrl else None,
        "last_error": ctrl.last_error if ctrl else None,
        "cursor_updated_at": ctrl.cursor_updated_at if ctrl else None,
        "cursor_id": ctrl.cursor_id if ctrl else None,
        "session_started_at": ctrl.session_started_at if ctrl else None,
        "batch_size": ctrl.batch_size if ctrl else DEFAULT_BATCH_SIZE,
        "concurrency": ctrl.concurrency if ctrl else DEFAULT_CONCURRENCY,
        "worker_instance_id": ctrl.worker_instance_id if ctrl else None,
        "worker_heartbeat_at": ctrl.worker_heartbeat_at if ctrl else None,
        "max_rows": ctrl.max_rows if ctrl else DEFAULT_MAX_ROWS,
        "rows_per_minute": ctrl.rows_per_minute if ctrl else DEFAULT_ROWS_PER_MINUTE,
        "session_rows": ctrl.session_rows if ctrl else 0,
        "enabled": config.ENABLED,
        "skip_unchanged": config.SKIP_UNCHANGED,
        "current_run": {
            "batch_number": _run_state.batch_number,
            "rows_attempted": _run_state.rows_attempted,
            "rows_inserted": _run_state.rows_inserted,
            "rows_merged": _run_state.rows_merged,
            "errors_count": _run_state.errors_count,
            "rows_unchanged": _run_state.rows_unchanged,
            "extra_delay_sec": _run_state.extra_delay_sec,
            "last_batch_at": _run_state.last_batch_at,
        } if running_here else None,
    }


# ─────────────────────────────────────────────────────────────────────────────
# Dry run -- structurally separate, synchronous, provably non-mutating.
# Never touches _current_task/_stop_event/the control row's cursor.
# ─────────────────────────────────────────────────────────────────────────────
async def run_dry_run(client: httpx.AsyncClient, batch_size: int, concurrency: int,
                       max_pages: int = DEFAULT_DRY_RUN_PAGES) -> dict[str, Any]:
    ctrl = await state.read_control(client)
    after_ts = ctrl.cursor_updated_at if ctrl else None
    after_id = ctrl.cursor_id if ctrl else None

    rows_previewed = would_insert = would_merge = would_need_review = would_error = 0
    sample: list[dict[str, Any]] = []

    for _ in range(max_pages):
        page = await fetch_page(client, after_ts, after_id, batch_size)
        if not page:
            break
        for chunk in _chunked(page, concurrency):
            results = await asyncio.gather(
                *(match.ingest_backfill_row(client, row, dry_run=True) for row in chunk))
            for r in results:
                rows_previewed += 1
                if not r.ok:
                    would_error += 1
                elif r.is_new:
                    would_insert += 1
                else:
                    would_merge += 1
                if r.needs_review:
                    would_need_review += 1
                if len(sample) < 20:
                    sample.append({
                        "source_row_id": r.source_row_id, "ok": r.ok, "is_new": r.is_new,
                        "match_method": r.match_method, "match_confidence": r.match_confidence,
                        "needs_review": r.needs_review, "error": r.error,
                    })
        last_row = page[-1]
        # Local variables only -- never written to state.advance_cursor /
        # master_candidates_backfill_control. This is the entire non-
        # mutation guarantee for dry-run in one place.
        after_ts, after_id = last_row.get("updated_at"), str(last_row.get("id"))

    return {
        "rows_previewed": rows_previewed, "would_insert": would_insert,
        "would_merge": would_merge, "would_need_review": would_need_review,
        "would_error": would_error, "sample": sample,
    }
