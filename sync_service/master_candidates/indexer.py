"""
sync_service/master_candidates/indexer.py

Two things live here:
  1. transform_row()  — pure function: master_candidates row (dict) → Typesense doc
  2. run_index_loop() — background worker: polls Supabase, upserts to Typesense
"""

import asyncio
import json
import logging
import re
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx

from .config import (
    HTTP_TIMEOUT_SUPABASE, INDEX_CATCHUP_AFTER_HOURS, INDEX_CATCHUP_ENABLED, INDEX_SETTLE_SEC,
    SB_HEADERS, SUPABASE_REST,
)
from .log_safety import safe_error
from .pipeline import failures as failure_store
from .state import RunLog, advance_cursor, heartbeat, read_control
from .typesense_client import delete_id, upsert_batch_detailed

logger = logging.getLogger(__name__)


# ── Selected columns pulled from master_candidates ─────────────────────────
# Everything the transformer needs; nothing huge (no raw_profile_by_source,
# no full experience/education arrays — those stay in Postgres for detail view).
#
# job_function/company_industry/gender/dob/marital_status/disability/
# desired_job_type/employment_status_pref/work_auth_countries were added
# after confirming their exact column definitions against the real
# `master_candidates` DDL (see verify_master_candidates_columns.py for the
# live-database consistency check) — see transform_row() for how each is
# mapped; several need parsing (dob is free-text, not a date column;
# desired_job_type/employment_status_pref are single delimited text columns,
# not arrays).
SELECT_COLUMNS = ",".join([
    "id","primary_source","sources","linkedin_url","full_name","title","headline",
    "summary","profile_picture_url","location","country","industry","seniority",
    "followers","company_name","current_location","functional_area","role",
    "job_function","company_industry",
    "gender","dob","marital_status","disability",
    "desired_job_type","employment_status_pref","work_auth_countries",
    "skills","experience","education","certifications","languages","contact_availability",
    "available_emails","available_phones","preferred_locations",
    "current_ctc_lacs","expected_ctc_lacs","current_ctc_display",
    "notice_period_days","notice_period_display",
    "total_experience_months","experience_display",
    "has_full_profile","has_contact","data_freshness","last_active_date",
    "updated_at",
])


# ── Pure transformer ───────────────────────────────────────────────────────
def _to_ts(v: Any) -> int:
    """String/timestamp → unix seconds; None → 0."""
    if v is None:
        return 0
    if isinstance(v, (int, float)):
        return int(v)
    try:
        # Postgres returns "2026-07-08T04:00:00.123+00:00"
        s = str(v).replace("Z", "+00:00")
        return int(datetime.fromisoformat(s).timestamp())
    except Exception:
        return 0


def _truncate(s: Any, n: int) -> str | None:
    if not s:
        return None
    s = str(s)
    return s if len(s) <= n else s[:n]


# dob is stored as free-text (e.g. "12 Apr 1988"), not a Postgres date column
# — a handful of common formats covers what's been observed; anything else
# (or missing/garbage dob) falls back to None rather than raising, so one
# malformed row never blocks indexing the rest of the document.
_DOB_FORMATS = ["%d %b %Y", "%d %B %Y", "%Y-%m-%d", "%d/%m/%Y", "%d-%m-%Y", "%m/%d/%Y"]


def _parse_age_years(dob: Any) -> int | None:
    """Future-analytics field only (see implementation plan) — never exposed
    as a search filter in this pass. Age is computed relative to indexing
    time, not stored/cached, so it stays correct as documents get reindexed."""
    if not dob:
        return None
    s = str(dob).strip()
    for fmt in _DOB_FORMATS:
        try:
            born = datetime.strptime(s, fmt)
        except ValueError:
            continue
        today = datetime.now(timezone.utc).replace(tzinfo=None)
        years = today.year - born.year - ((today.month, today.day) < (born.month, born.day))
        return years if 0 <= years <= 120 else None
    return None


def _split_multi_value(raw: Any) -> list[str]:
    """desired_job_type/employment_status_pref are single TEXT columns that
    can encode multiple preferences in one delimited string (e.g. observed:
    "Permanent / Temporary") rather than a real Postgres array — heuristic
    split on '/' and ',', trimmed, empties dropped. Never raises. Worth
    spot-checking against more live rows if the delimiter convention turns
    out to vary."""
    if not raw:
        return []
    return [p.strip() for p in re.split(r"[/,]", str(raw)) if p.strip()]


def transform_row(row: dict[str, Any]) -> dict[str, Any]:
    """Row from master_candidates → Typesense document."""
    skills_list = [str(s) for s in (row.get("skills") or []) if s]

    experience = row.get("experience") or []
    all_titles     = [e.get("title") for e in experience if isinstance(e, dict) and e.get("title")]
    all_employers  = [e.get("company_name") for e in experience if isinstance(e, dict) and e.get("company_name")]

    education = row.get("education") or []
    schools         = [e.get("school_name") for e in education if isinstance(e, dict) and e.get("school_name")]
    degrees         = [e.get("degree")      for e in education if isinstance(e, dict) and e.get("degree")]
    fields_of_study = [e.get("field_of_study") for e in education if isinstance(e, dict) and e.get("field_of_study")]

    certifications = row.get("certifications") or []
    cert_names     = [c.get("name") for c in certifications if isinstance(c, dict) and c.get("name")]

    doc: dict[str, Any] = {
        "id":                    str(row["id"]),
        "full_name":             row.get("full_name") or "",
        "title":                 row.get("title") or "",
        "headline":              _truncate(row.get("headline"), 300),
        "summary_short":         _truncate(row.get("summary"), 1500),

        "skills_text":           " ".join(skills_list),
        "all_titles_text":       " ".join([t for t in all_titles if t]),
        "all_employers_text":    " ".join([e for e in all_employers if e]),
        "schools_text":          " ".join([s for s in schools if s]),
        "degrees_text":          " ".join([d for d in degrees if d]),
        "fields_of_study_text":  " ".join([f for f in fields_of_study if f]),
        "certifications_text":   " ".join([c for c in cert_names if c]),

        "skills":               skills_list,
        "all_titles":           [t for t in all_titles if t],
        "all_employers":        [e for e in all_employers if e],
        "current_employer":     row.get("company_name"),
        "location":             row.get("current_location") or row.get("location"),
        "preferred_locations":  list(row.get("preferred_locations") or []),
        "schools":              [s for s in schools if s],
        "degrees":              [d for d in degrees if d],
        "fields_of_study":      [f for f in fields_of_study if f],

        "has_full_profile": bool(row.get("has_full_profile")),
        "has_contact":      bool(row.get("has_contact")),
        "sources":          list(row.get("sources") or []),
        "primary_source":   row.get("primary_source") or "unknown",
        "seniority":        row.get("seniority"),
        "country":          row.get("country"),

        # Fix: these two were already selected from Postgres above but never
        # actually written into the Typesense doc — a pre-existing gap found
        # during the search-suggestions investigation.
        "industry":         row.get("industry"),
        "functional_area":  row.get("functional_area"),

        # Confirmed live suggestion dimensions (5 of the 15) — same "eventually
        # facet + filter" treatment as seniority/country.
        "job_function":     row.get("job_function"),
        "company_industry": row.get("company_industry"),

        # Future-analytics-only fields (see implementation plan) — indexed
        # now so a later analytics/filter feature doesn't need a second
        # schema migration, but NOT exposed as search filters or suggestion
        # dimensions in this pass. Raw `dob` itself is deliberately never
        # sent to Typesense — only the derived age.
        "gender":                 row.get("gender"),
        "age_years":              _parse_age_years(row.get("dob")),
        "marital_status":         row.get("marital_status"),
        "disability":             row.get("disability"),
        "desired_job_type":       _split_multi_value(row.get("desired_job_type")),
        "employment_status_pref": _split_multi_value(row.get("employment_status_pref")),
        "work_auth_countries":    list(row.get("work_auth_countries") or []),

        "total_experience_months": row.get("total_experience_months") or 0,
        "current_ctc_lacs":        float(row["current_ctc_lacs"]) if row.get("current_ctc_lacs") is not None else None,
        "expected_ctc_lacs":       float(row["expected_ctc_lacs"]) if row.get("expected_ctc_lacs") is not None else None,
        "notice_period_days":      row.get("notice_period_days") or 0,
        "followers":               row.get("followers") or 0,
        "data_freshness_ts":       _to_ts(row.get("data_freshness") or row.get("updated_at")),
        "last_active_date_ts":     _to_ts(row.get("last_active_date")),

        "languages":              [l.get("name") for l in (row.get("languages") or [])
                                   if isinstance(l, dict) and l.get("name")],
        # Separate, brand-new field carrying the IDENTICAL data as
        # `languages` above — production's existing `languages` field stays
        # retrieve-only and untouched; this filterable/faceted sibling is
        # what search_api.py's languages filter and the suggestion
        # aggregator actually use (see typesense_client.py's schema comment).
        "languages_filter":       [l.get("name") for l in (row.get("languages") or [])
                                   if isinstance(l, dict) and l.get("name")],
        "last_active_date":       str(row.get("last_active_date")) if row.get("last_active_date") else None,
        "contact_personal_email": bool((row.get("contact_availability") or {}).get("personal_email")),
        "contact_phone":          bool((row.get("contact_availability") or {}).get("phone")),
        "summary_full":           _truncate(row.get("summary"), 4000),

        "experience_json":     json.dumps((row.get("experience") or [])[:20], ensure_ascii=False),
        "education_json":      json.dumps((row.get("education") or [])[:10], ensure_ascii=False),
        "certifications_json": json.dumps((row.get("certifications") or [])[:15], ensure_ascii=False),
        "emails_json":         json.dumps(row.get("available_emails") or [], ensure_ascii=False),
        "phones_json":         json.dumps(row.get("available_phones") or [], ensure_ascii=False),

        "linkedin_url":            row.get("linkedin_url"),
        "profile_picture_url":     row.get("profile_picture_url"),
        "current_ctc_display":     row.get("current_ctc_display"),
        "experience_display":      row.get("experience_display"),
        "notice_period_display":   row.get("notice_period_display"),

        # Kept with the document but not part of the schema: which version of
        # the master it shows, and when it was built (pipeline/documents.py).
        "source_updated_at":       row.get("updated_at"),
        "indexed_at":              datetime.now(timezone.utc).isoformat(),
    }
    return {k: v for k, v in doc.items() if v is not None}


# ── Fetch page of rows updated after cursor ────────────────────────────────
async def _fetch_updated_since(
    client: httpx.AsyncClient,
    after_ts: str | None,
    after_id: str | None,
    settled_before: str,
    batch_size: int,
    columns: str = SELECT_COLUMNS,
) -> list[dict]:
    """One page ordered by (updated_at, id).

    The id tie-break stops rows that share a timestamp from being skipped at
    a page edge. `settled_before` leaves out rows written in the last few
    seconds: updated_at is the START time of the writing transaction, so a
    slower transaction can commit behind a cursor that already moved on.

    `updated_at=gte` is redundant with the OR but gives Postgres an index
    condition; see backfill/worker.py::fetch_page for the incident."""
    params: list[tuple[str, str]] = [
        ("select", columns),
        ("order", "updated_at.asc,id.asc"),
        ("limit", str(batch_size)),
        ("updated_at", f"lte.{settled_before}"),
    ]
    if after_ts and after_id:
        params.append(("updated_at", f"gte.{after_ts}"))
        params.append(("or", f"(updated_at.gt.{after_ts},and(updated_at.eq.{after_ts},id.gt.{after_id}))"))
    elif after_ts:
        params.append(("updated_at", f"gt.{after_ts}"))
    r = await client.get(
        f"{SUPABASE_REST}/master_candidates",
        headers=SB_HEADERS, params=params, timeout=HTTP_TIMEOUT_SUPABASE,
    )
    r.raise_for_status()
    return r.json()


def _build_docs(rows: list[dict]) -> tuple[list[dict], list[dict]]:
    """Transform rows one at a time so a malformed row is reported instead of
    blocking the cursor for everyone behind it. Only the exception type is
    kept: its message can quote candidate data."""
    docs, failures = [], []
    for row in rows:
        try:
            docs.append(transform_row(row))
        except Exception as e:
            failures.append({"id": str(row.get("id")), "error": f"transform_failed: {type(e).__name__}",
                             "transient": False})
    return docs, failures


# ── Index specific masters (admin routes, retries, jobs) ───────────────────
async def index_ids_detailed(client: httpx.AsyncClient, ids: list[str]) -> tuple[list[str], list[dict], list[str]]:
    """Returns (indexed ids, failures, ids that no longer exist in Postgres).
    A document whose master is gone is removed from the index."""
    if not ids:
        return [], [], []
    r = await client.get(
        f"{SUPABASE_REST}/master_candidates",
        headers=SB_HEADERS,
        params={"select": SELECT_COLUMNS, "id": f"in.({','.join(ids)})"},
        timeout=HTTP_TIMEOUT_SUPABASE,
    )
    r.raise_for_status()
    rows = r.json()
    docs, failures = _build_docs(rows)
    _, rejected = await upsert_batch_detailed(client, docs)
    failures += rejected
    failed = {f["id"] for f in failures}
    found = {str(row["id"]) for row in rows}
    gone = [i for i in ids if i not in found]
    for i in gone:
        await delete_id(client, i)
    return [i for i in ids if i in found and i not in failed], failures, gone


async def index_ids(client: httpx.AsyncClient, ids: list[str]) -> tuple[int, list[str]]:
    indexed, failures, _ = await index_ids_detailed(client, ids)
    return len(indexed), [f"{f['id']}: {f['error']}" for f in failures]


# ── Background loop ────────────────────────────────────────────────────────
PROCESS = "index"
CATCHUP_PROCESS = "index_catchup"
MAX_BATCHES_PER_CYCLE = 20
ERROR_SLEEP_SEC = 15
ERROR_MAX_SLEEP_SEC = 300
HOLD_SLEEP_SEC = 300
# A page the index cannot take is tried this often before its documents are
# stored as failed work and the cursor moves on.
PAGE_ATTEMPTS = 3
RETRY_EVERY_SEC = 300
RETRY_BATCH = 100

# Liveness of the loop itself, reported by /health. monotonic() so a clock
# change on the host can't make a healthy loop look dead.
_last_tick: float | None = None
_next_retry_at = 0.0
_page_attempts: tuple[Any, int] = (None, 0)   # (cursor, failed attempts there)
_catchup_held_since: str | None = None        # oldest waiting row, while holding


class PageHeld(Exception):
    """The search index refused a page for a reason that may pass."""


def loop_age_sec() -> float | None:
    """Seconds since the loop last made progress; None if it never started."""
    return None if _last_tick is None else time.monotonic() - _last_tick


def catchup_held_since() -> str | None:
    return _catchup_held_since


def _mark_tick() -> None:
    global _last_tick
    _last_tick = time.monotonic()


async def _hold_catchup(client: httpx.AsyncClient, oldest: str) -> bool:
    """True if this backlog is historical and nobody allowed the catch-up."""
    global _catchup_held_since
    age = datetime.now(timezone.utc) - datetime.fromisoformat(oldest.replace("Z", "+00:00"))
    if INDEX_CATCHUP_ENABLED or age < timedelta(hours=INDEX_CATCHUP_AFTER_HOURS):
        _catchup_held_since = None
        return False
    allowed = await read_control(client, CATCHUP_PROCESS)
    if allowed and allowed.should_run:
        _catchup_held_since = None
        return False
    if _catchup_held_since is None:
        logger.warning(f"[mc-index] backlog since {oldest} waits for approval (index_catchup)")
    _catchup_held_since = oldest
    return True


async def _settle_page(client: httpx.AsyncClient, cursor: Any, sent: int, indexed: int, failures: list[dict]) -> None:
    """Decide whether the cursor may pass this page. Raises PageHeld if not.

    Everything rejected, or a temporary error, usually means the index is in
    trouble and not the documents: repeat the page. After PAGE_ATTEMPTS the
    failures are stored for a later retry, so one bad document can never
    block the people behind it, and none is ever lost."""
    global _page_attempts
    if not failures:
        _page_attempts = (None, 0)
        return
    in_trouble = any(f.get("transient") for f in failures) or (sent > 1 and indexed == 0)
    tries = _page_attempts[1] + 1 if _page_attempts[0] == cursor else 1
    if in_trouble and tries < PAGE_ATTEMPTS:
        _page_attempts = (cursor, tries)
        raise PageHeld(f"{len(failures)} of {sent} documents refused, attempt {tries}: {failures[0]['error']}")
    await failure_store.record(client, "index", failures)   # raises if not stored: cursor stays
    _page_attempts = (None, 0)


async def _retry_failures(client: httpx.AsyncClient) -> None:
    """Index documents whose retry time has come. Runs apart from the cursor."""
    global _next_retry_at
    if time.monotonic() < _next_retry_at:
        return
    _next_retry_at = time.monotonic() + RETRY_EVERY_SEC
    ids = await failure_store.due(client, "index", RETRY_BATCH)
    if not ids:
        return
    indexed, failures, gone = await index_ids_detailed(client, ids)
    await failure_store.resolve(client, "index", indexed + gone)
    await failure_store.record(client, "index", failures)
    logger.info(f"[mc-index] retried {len(ids)}: indexed={len(indexed)} failed={len(failures)} gone={len(gone)}")


async def _mark(client: httpx.AsyncClient, ids: list[str]) -> None:
    from .pipeline.sync import mark      # here, because pipeline imports this module
    await mark(client, "index", "index", ids, kind="master")


async def _run_cycle(client: httpx.AsyncClient) -> float:
    """One poll cycle. Returns how long to sleep before the next one."""
    ctrl = await read_control(client, PROCESS)
    if not ctrl:
        logger.warning("[mc-index] no control row; sleeping 30s")
        return 30

    await heartbeat(client, PROCESS)
    if not ctrl.should_run:
        return min(ctrl.poll_interval_sec, 30)

    cursor_ts = ctrl.cursor_updated_at
    # The control table's generic second cursor column. For this process it
    # holds the last indexed master_candidates.id.
    cursor_id = ctrl.cursor_naukri_id

    def settled() -> str:
        return (datetime.now(timezone.utc) - timedelta(seconds=INDEX_SETTLE_SEC)).isoformat()

    if _catchup_held_since:   # don't fetch whole pages just to look at their age
        probe = await _fetch_updated_since(client, cursor_ts, cursor_id, settled(), 1, "id,updated_at")
        if probe and await _hold_catchup(client, probe[0]["updated_at"]):
            return HOLD_SLEEP_SEC

    # A run is logged only once there is something to index: an idle loop
    # used to add 1,440 empty rows a day.
    run, started = RunLog(client, PROCESS), False
    status, note = "ok", None
    try:
        for _ in range(MAX_BATCHES_PER_CYCLE):
            _mark_tick()
            rows = await _fetch_updated_since(client, cursor_ts, cursor_id, settled(), ctrl.batch_size)
            if not rows:
                break
            if not started:
                if await _hold_catchup(client, rows[0]["updated_at"]):
                    return HOLD_SLEEP_SEC
                started = True
                await run.start(cursor_before=ctrl.cursor_updated_at)

            await _mark(client, [str(r["id"]) for r in rows])
            docs, failures = _build_docs(rows)
            indexed, rejected = await upsert_batch_detailed(client, docs)
            failures += rejected
            for f in failures:
                logger.error(f"[mc-index] document failed master_id={f['id']} error={f['error']}")
            run.bump(batches=1, processed=len(rows), indexed=indexed, errors=len(failures),
                     first_error=f"{failures[0]['id']}: {failures[0]['error']}" if failures else None)
            await _settle_page(client, (cursor_ts, cursor_id), len(rows), indexed, failures)

            cursor_ts, cursor_id = rows[-1]["updated_at"], str(rows[-1]["id"])
            await advance_cursor(client, PROCESS, cursor_updated_at=cursor_ts, cursor_naukri_id=cursor_id)
            if len(rows) < ctrl.batch_size:
                break

            # A full cycle can outlast the 2 minutes after which the status
            # RPC calls a worker stale.
            await heartbeat(client, PROCESS)

            # Respect the UI toggle mid-cycle
            fresh = await read_control(client, PROCESS)
            if not fresh or not fresh.should_run:
                status = "paused_mid_run"
                break
        else:
            note = f"batch_cap after {run.batches} batches"
        await _retry_failures(client)
        if started:
            await _mark(client, [])
    except Exception as e:
        # Otherwise the run row stays 'running' forever.
        if started:
            await _mark(client, [])
            await run.finish("error", cursor_after=cursor_ts, note=f"stopped: {safe_error(e)}")
        raise

    if started:
        try:   # only for the daily figures
            await failure_store._rpc(client, "pipeline_ledger_add", {"p_stage": "index", "p_mode": "live", "p_method": "index_loop",
                                     "p": {"rows": run.rows_processed, "changed": run.rows_indexed, "failed": run.errors_count}})
        except Exception as e:
            logger.info(f"[mc-index] daily figures not updated: {safe_error(e)}")
        await run.finish(status, cursor_after=cursor_ts, note=note or
                         f"processed={run.rows_processed} indexed={run.rows_indexed} failed={run.errors_count}")
    return ctrl.poll_interval_sec


async def run_index_loop() -> None:
    """Poll forever. Cursor and heartbeat live in Supabase, so state survives
    restarts. Every await that can fail sits inside the try: a single failed
    control read outside it used to end this task for good while the API
    stayed healthy."""
    logger.info("[mc-index] starting index loop")
    errors = 0
    async with httpx.AsyncClient() as client:
        while True:
            _mark_tick()
            try:
                delay = await _run_cycle(client)
                errors = 0
            except PageHeld as e:
                errors += 1
                logger.warning(f"[mc-index] page held: {e}")
                delay = min(ERROR_SLEEP_SEC * 2 ** (errors - 1), ERROR_MAX_SLEEP_SEC)
            except Exception as e:
                errors += 1
                logger.exception(f"[mc-index] cycle failed: {type(e).__name__}")
                delay = min(ERROR_SLEEP_SEC * 2 ** min(errors - 1, 8), ERROR_MAX_SLEEP_SEC)
            await asyncio.sleep(delay)
