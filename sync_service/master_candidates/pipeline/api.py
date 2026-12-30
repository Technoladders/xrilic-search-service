"""
sync_service/master_candidates/pipeline/api.py

Routes of the Candidate Pipeline page, all under /mc/admin/pipeline and all
for global superadmins, checked here on the server. Lists and look-ups are
POST so names, emails and ids never end up in URLs or access logs.

Dashboard numbers are cached in this process: however many tabs are open,
the database is asked once per interval.
"""
import asyncio
import hashlib
import json
import logging
import re
import time
from datetime import date
from typing import Any, Awaitable, Callable
from urllib.parse import quote

import httpx
from fastapi import APIRouter, Depends, Header, HTTPException, Request

from .. import indexer
from ..backfill.api import require_global_superadmin
from ..config import HTTP_TIMEOUT_SUPABASE, SB_HEADERS, SUPABASE_URL
from ..log_safety import safe_error
from . import config, documents, explain, jobs, reindex, sync
from .db import insert, rpc, select

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/mc/admin/pipeline", tags=["candidate_pipeline"])

FILTER_KEYS = {"from", "to", "activity", "completeness", "master", "index", "failed", "retry", "needs_source", "login_needed",
               "enrich_failed", "method", "source", "job", "job_outcome", "operator", "q", "processing", "last_job", "checked",
               "resume", "resume_event", "resume_from", "resume_to"}
UUID = re.compile(r"^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$", re.I)
ACTIONS = ("sync", "index", "verify", "find_unsynced", "inventory", "reindex", "switch_index")


# ── Helpers ────────────────────────────────────────────────────────────────
_admins: dict[str, tuple[float, str]] = {}


async def viewer(authorization: str | None = Header(None)) -> str:
    """For reading: a positive role check is remembered for a minute.
    Everything that changes something uses changer."""
    key = hashlib.sha256((authorization or "").encode()).hexdigest()
    hit = _admins.get(key)
    if hit and hit[0] > time.monotonic():
        return hit[1]
    user = await require_global_superadmin(authorization)
    if len(_admins) > 200:
        _admins.clear()
    _admins[key] = (time.monotonic() + 60, user)
    return user


async def changer(user: str = Depends(require_global_superadmin)) -> str:
    """For everything that changes something: a fresh role check, and never in read-only mode."""
    if config.READ_ONLY:
        raise HTTPException(409, "This page is read-only for now (MC_PIPELINE_READ_ONLY). Nothing was changed.")
    return user


_cache: dict[str, tuple[float, Any]] = {}
_locks: dict[str, asyncio.Lock] = {}


async def cached(key: str, seconds: float, load: Callable[[], Awaitable[Any]]) -> Any:
    hit = _cache.get(key)
    if hit and hit[0] > time.monotonic():
        return hit[1]
    async with _locks.setdefault(key, asyncio.Lock()):    # one loader; the others wait for its answer
        hit = _cache.get(key)
        if hit and hit[0] > time.monotonic():
            return hit[1]
        value = await load()
        if len(_cache) > 300:
            _cache.clear()
        _cache[key] = (time.monotonic() + seconds, value)
        return value


def clear_cache() -> None:
    _cache.clear()
    _broad.clear()


# Selections the database gave up on. An open page asks again every minute; without this memory each time would cost the
# database the full 8 seconds again.
_broad: dict[str, float] = {}
BROAD_SECONDS = 600


def _too_broad(args: dict | None) -> HTTPException:
    if ((args or {}).get("f") or {}).get("master") in ("missing", "absent"):
        return HTTPException(422, "Comparing everyone with master takes too long for a live list. Add a capture date, "
                                  "or start 'Find people missing in master' in Jobs & Backfill.")
    return HTTPException(422, "This selection is too broad to read quickly. Add a date range or another filter.")


async def call(name: str, args: dict | None = None) -> Any:
    """RPC with answers a person can act on instead of a bare 500."""
    key = f"{name}:{json.dumps(args or {}, sort_keys=True, default=str)}"
    if _broad.get(key, 0) > time.monotonic():
        raise _too_broad(args)
    async with httpx.AsyncClient() as client:
        try:
            return await rpc(client, name, args)
        except httpx.HTTPStatusError as e:
            body = {}
            try:
                body = e.response.json()
            except ValueError:
                pass
            code = body.get("code")
            if code == "57014":
                if len(_broad) > 300:
                    _broad.clear()
                _broad[key] = time.monotonic() + BROAD_SECONDS
                raise _too_broad(args)
            if code == "P0001":      # raised on purpose by our own functions
                raise HTTPException(422, str(body.get("message"))[:200])
            if code in ("PGRST202", "42883", "42P01"):
                raise HTTPException(503, "The pipeline database objects are not installed yet.")
            logger.error(f"[mc-pipeline] {name}: {safe_error(e)}")
            raise HTTPException(502, "The database could not answer. Try again shortly.")
        except httpx.HTTPError as e:
            logger.error(f"[mc-pipeline] {name}: {safe_error(e)}")
            raise HTTPException(502, "The database could not be reached. Try again shortly.")


def clean_filters(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise HTTPException(422, "filters must be an object")
    unknown = set(raw) - FILTER_KEYS
    if unknown:
        raise HTTPException(422, f"unknown filter: {sorted(unknown)[0]}")
    f = {k: v for k, v in raw.items() if v not in (None, "", [], False)}
    for k in ("from", "to", "resume_from", "resume_to"):
        if k in f:
            try:
                date.fromisoformat(f[k])
            except (ValueError, TypeError):
                raise HTTPException(422, "dates must look like 2026-12-24")
    for k in ("job", "operator"):
        if k in f and not UUID.match(str(f[k])):
            raise HTTPException(422, f"{k} must be an id")
    if "activity" in f and f["activity"] != "new" and "from" not in f:
        raise HTTPException(422, "Choose a date range for this filter.")
    if "resume_event" in f and "resume_from" not in f:
        raise HTTPException(422, "Choose a date range for this filter.")
    return f


async def body_of(request: Request) -> dict:
    try:
        b = await request.json()
    except ValueError:
        b = None
    if not isinstance(b, dict):
        raise HTTPException(422, "a JSON object is expected")
    return b


async def _add_documents(rows: list[dict]) -> bool:
    """Ask the search index itself about the people on this page."""
    ids = [r["master_id"] for r in rows if r.get("master_id")]
    if not ids:
        return True
    try:
        async with httpx.AsyncClient() as client:
            docs = await documents.fetch(client, list(set(ids)))
    except Exception as e:
        logger.warning(f"[mc-pipeline] search index not reachable: {safe_error(e)}")
        return False
    for r in rows:
        if r.get("master_id"):
            r["document"] = documents.state(docs.get(r["master_id"]), r["master_updated_at"])
            r["document_indexed_at"] = (docs.get(r["master_id"]) or {}).get("indexed_at")
    return True


async def _name(user_id: str) -> str | None:
    async with httpx.AsyncClient() as client:
        try:
            rows = await select(client, "hr_employees", {"user_id": f"eq.{user_id}", "select": "first_name,last_name", "limit": "1"})
        except httpx.HTTPError:
            return None
    return " ".join(x for x in (rows[0]["first_name"], rows[0]["last_name"]) if x) if rows else None


HOUR = re.compile(r"([01]\d|2[0-3]):[0-5]\d")


@router.post("/history-limits")
async def history_limits(request: Request, user: str = Depends(changer)) -> dict:
    """How many people from before tracking are done a day and a minute, and between which hours."""
    b = await body_of(request)
    day, minute, start, end = b.get("a_day"), b.get("a_minute"), b.get("from") or None, b.get("to") or None
    if not (type(day) is int and 0 <= day <= config.HISTORY_MAX_PER_DAY):
        raise HTTPException(422, f"People a day must be between 0 and {config.HISTORY_MAX_PER_DAY}.")
    if not (type(minute) is int and 1 <= minute <= config.HISTORY_MAX_PER_MINUTE):
        raise HTTPException(422, f"People a minute must be between 1 and {config.HISTORY_MAX_PER_MINUTE}.")
    if (start is None) != (end is None) or start and not (HOUR.fullmatch(str(start)) and HOUR.fullmatch(str(end)) and start != end):
        raise HTTPException(422, "Give both hours as HH:MM, or none for the whole day.")
    ok = await call("pipeline_set_history", {"p_daily": day, "p_per_minute": minute, "p_from": start, "p_to": end,
                                             "p_actor": user, "p_actor_name": await _name(user)})
    clear_cache()
    if not ok:
        raise HTTPException(503, "The history switch is not installed yet.")
    return {"ok": True}


# ── Reading ────────────────────────────────────────────────────────────────
@router.get("/overview")
async def overview(day: str | None = None, _: str = Depends(viewer)) -> dict:
    if day:
        clean_filters({"from": day})

    async def load() -> dict:
        o = await call("pipeline_overview", {"p_day": day})
        o["read_only"] = config.READ_ONLY
        o["workers"] = {
            "index": {"enabled": indexer.loop_age_sec() is not None, "age_sec": indexer.loop_age_sec(),
                      "catchup_waiting_since": indexer.catchup_held_since()},
            "sync": {"enabled": config.SYNC_ENABLED, "age_sec": sync.loop_age_sec()},
            "sync_history": {"enabled": config.SYNC_ENABLED and config.HISTORY_ENABLED, "age_sec": sync.loop_age_sec(),
                             "max_a_day": config.HISTORY_MAX_PER_DAY, "max_a_minute": config.HISTORY_MAX_PER_MINUTE},
            "jobs": {"enabled": config.JOBS_ENABLED, "age_sec": jobs.loop_age_sec()}}
        async with httpx.AsyncClient() as client:
            try:
                o["search_index"] = await documents.collection_info(client)
            except Exception as e:
                logger.warning(f"[mc-pipeline] collection info: {safe_error(e)}")
                o["search_index"] = None
        return o
    return await cached(f"overview:{day}", 10, load)


@router.post("/profiles")
async def profiles(request: Request, _: str = Depends(viewer)) -> dict:
    b = await body_of(request)
    f, limit = clean_filters(b.get("filters") or {}), max(1, min(int(b.get("limit") or 50), 100))
    after = b.get("after")
    if after is not None and not (isinstance(after, dict) and UUID.match(str(after.get("id")))):
        raise HTTPException(422, "bad position")
    refuse_rare(f)
    await resumes_ready(f)
    rows = await call("pipeline_list", {"f": f, "p_sort": b.get("sort") or "updated", "p_desc": b.get("desc", True) is not False,
                                        "p_after": after, "p_limit": limit + 1})
    more, rows = len(rows) > limit, rows[:limit]
    verified = await _add_documents(rows)
    for r in rows:
        r["status"] = explain.describe(r)
    return {"rows": rows, "next": {"v": rows[-1]["sort_value"], "id": rows[-1]["id"]} if more else None, "search_verified": verified}


def exact_up_to(f: dict) -> int:
    """A dated list is bounded by the day, so it can be counted further than one over everybody."""
    return 50000 if f.get("from") else 10000


# Undated filters answered from a small table (queue, failures, jobs) can be counted far. All others read people one by one:
# measured on production, the first 1,000 take up to 4 s, and "over 1,000" says as much as "over 10,000".
SMALL = {"failed", "retry", "job", "processing", "last_job", "operator", "q"}


def quick_count(f: dict) -> tuple[int, int]:
    """How far to count for the screen, and for how many seconds to keep the answer."""
    if f.get("from") or f.get("resume_from"):
        return 50000, 15
    small = f.get("resume") in ("html", "login", "processing") or SMALL & set(f) or f.get("master") in ("pending", "outdated", "failed", "backlog") or f.get("index") in ("failed", "missing", "stale")
    return (10000, 15) if small else (1000, 300)


# Classes with so few people that looking for them without a date reads the whole table (6 GB in production).
RARE = {"search_only"} | (set() if config.CLASS_INDEXES else {"empty", "full_unverified", "unknown"})


def refuse_rare(f: dict) -> None:
    if f.get("completeness") and set(f["completeness"]) <= RARE and not set(f) - {"completeness", "source", "method", "needs_source"}:
        raise HTTPException(422, "Very few people are in this group, so finding them would read the whole table. Choose capture dates as well.")


@router.post("/count")
async def count(request: Request, _: str = Depends(viewer)) -> dict:
    f = clean_filters((await body_of(request)).get("filters") or {})
    refuse_rare(f)
    await resumes_ready(f)
    cap, seconds = quick_count(f)
    return await cached(f"count:{sorted(f.items(), key=lambda x: x[0])}", seconds, lambda: call("pipeline_count", {"f": f, "p_cap": cap}))


@router.post("/trace")
async def trace(request: Request, _: str = Depends(viewer)) -> dict:
    b = await body_of(request)
    by, value = b.get("by") or "id", str(b.get("value") or "").strip()
    if by not in ("id", "master_id", "username", "email") or not value:
        raise HTTPException(422, "look up by id, master_id, username or email")
    if by in ("id", "master_id") and not UUID.match(value):
        raise HTTPException(422, "this is not a valid id")
    t = await call("pipeline_trace", {"p_by": by, "p_value": value})
    if not t:
        raise HTTPException(404, "No candidate found")
    doc, reachable = None, True
    if t.get("master_id"):
        try:
            async with httpx.AsyncClient() as client:
                doc = (await documents.fetch(client, [t["master_id"]], explain.INDEX_FIELDS)).get(t["master_id"])
        except Exception as e:
            reachable = False
            logger.warning(f"[mc-pipeline] search index not reachable: {safe_error(e)}")
    if t["person"]:
        if reachable and t.get("master_id"):
            t["person"]["document"] = documents.state(doc, t["person"]["master_updated_at"])
        t["person"]["status"] = explain.describe(t["person"])
        t["resume"] = await optional("pipeline_resume_detail", {"p_id": t["person"]["id"]})
    return {**t, "document": doc, "search_reachable": reachable, "comparison": explain.compare(t["source"], t["master"], doc),
            "timeline": explain.timeline(t, doc),
            "failures": [{**f, "explained": explain.failure(f["stage"], f["category"], attempts=f["attempts"], next_retry_at=f["next_retry_at"],
                                                            status=f["status"])} for f in t["failures"]]}


async def optional(name: str, args: dict | None = None) -> Any:
    """For parts of the page whose migration may come later than this service: None instead of an error."""
    try:
        return await call(name, args)
    except HTTPException as e:
        if e.status_code != 503:
            raise
        return None


# ── Resumes (migration CP15) ───────────────────────────────────────────────
LINK_SECONDS = 120


async def resumes_ready(f: dict) -> None:
    """Before CP15 the database does not know the resume filters and would list, or hand to a job, everybody."""
    if any(k.startswith("resume") for k in f) and await cached("resumes:None", 15, lambda: optional("pipeline_resume_overview", {"p_day": None})) is None:
        raise HTTPException(503, "Resume filters need the resume tracking, which is not installed in the database yet.")


@router.get("/resumes")
async def resumes(day: str | None = None, _: str = Depends(viewer)) -> dict:
    if day:
        clean_filters({"from": day})
    o = await cached(f"resumes:{day}", 15, lambda: optional("pipeline_resume_overview", {"p_day": day}))
    return {"installed": o is not None, **(o or {})}


@router.post("/resume-link")
async def resume_link(request: Request, user: str = Depends(viewer)) -> dict:
    """An address of the stored file that works for two minutes. The storage path itself never reaches the browser."""
    b = await body_of(request)
    person = str(b.get("id") or "")
    if not UUID.match(person):
        raise HTTPException(422, "this is not a valid id")
    f = await call("pipeline_resume_file", {"p_id": person})
    if not f or not f.get("path"):
        raise HTTPException(404, "No resume is stored for this person.")
    async with httpx.AsyncClient() as client:
        try:
            r = await client.post(f"{SUPABASE_URL}/storage/v1/object/sign/{f['bucket']}/{quote(f['path'])}", headers=SB_HEADERS,
                                  json={"expiresIn": LINK_SECONDS}, timeout=HTTP_TIMEOUT_SUPABASE)
        except httpx.HTTPError as e:
            logger.error(f"[mc-pipeline] resume link: {safe_error(e)}")
            raise HTTPException(502, "The file storage could not be reached. Try again shortly.")
    signed = r.json().get("signedURL") if r.status_code == 200 else None
    if not signed:
        logger.warning(f"[mc-pipeline] resume link for {person}: storage answered {r.status_code}")
        raise HTTPException(404, "The stored file could not be found.")
    logger.info(f"[mc-pipeline] resume of {person} opened by {user}")
    name = re.sub(r"[^\w .()-]", "_", f.get("file_name") or f"resume.{f['path'].rsplit('.', 1)[-1]}")
    download = f"&download={quote(name)}" if b.get("download") else ""
    return {"url": f"{SUPABASE_URL}/storage/v1{signed}{download}", "expires_in": LINK_SECONDS, "mime": f.get("mime")}


@router.get("/history")
async def history(start: str, end: str, _: str = Depends(viewer)) -> Any:
    clean_filters({"from": start, "to": end})
    return await cached(f"history:{start}:{end}", 600,          # 30 days took 5 to 7 s on production
                        lambda: call("pipeline_history", {"p_from": start, "p_to": end}))


@router.get("/failures")
async def failure_list(stage: str | None = None, status: str | None = None, category: str | None = None, before: str | None = None,
                       _: str = Depends(viewer)) -> dict:
    rows = await call("pipeline_failure_list", {"p_stage": stage, "p_status": status, "p_category": category, "p_before": before, "p_limit": 51})
    more, rows = len(rows) > 50, rows[:50]
    for r in rows:
        r["explained"] = explain.failure(r["stage"], r["category"], attempts=r["attempts"], next_retry_at=r["next_retry_at"], status=r["status"])
    return {"rows": rows, "next": rows[-1]["last_failed_at"] if more else None}


@router.get("/extensions")
async def extensions(_: str = Depends(viewer)) -> Any:
    return await cached("extensions", 15, lambda: call("pipeline_extensions"))


JOB_COLUMNS = ("id,action,target,settings,status,dry_run,requested_name,estimated,processed,created_n,updated_n,unchanged_n,failed_n,"
               "skipped_n,note,last_error,created_at,started_at,finished_at,updated_at")


async def _read(table: str, params: dict[str, str]) -> list[dict]:
    async with httpx.AsyncClient() as client:
        try:
            return await select(client, table, params)
        except httpx.HTTPError as e:
            logger.error(f"[mc-pipeline] {table}: {safe_error(e)}")
            raise HTTPException(502, "The database could not answer. Try again shortly.")


@router.get("/jobs")
async def job_list(_: str = Depends(viewer)) -> Any:
    async def load() -> list[dict]:
        rows = await _read("pipeline_jobs", {"select": JOB_COLUMNS, "order": "created_at.desc", "limit": "100"})
        for r in rows:      # a list of 5,000 ids is of no use here
            r["target"] = {**r["target"], "ids": len(r["target"]["ids"])} if "ids" in r["target"] else r["target"]
        return rows
    return {"jobs": await cached("jobs", 2, load), "worker_enabled": config.JOBS_ENABLED,
            "limits": {"max_rows": config.JOB_MAX_ROWS, "batch_size": config.JOB_MAX_BATCH, "concurrency": config.JOB_MAX_CONCURRENCY},
            "defaults": config.JOB_DEFAULTS, "reindex": {"enabled": config.REINDEX_ENABLED, "limits": jobs.limits("reindex")[0], "defaults": config.REINDEX_DEFAULTS}}


@router.get("/search-copies")
async def search_copies(_: str = Depends(viewer)) -> dict:
    async def load() -> dict:
        async with httpx.AsyncClient() as client:
            try:
                return {"in_place": await reindex.plan(client, "in_place"), "new_copy": await reindex.plan(client, "new_copy"),
                        **await reindex.copies(client), "enabled": config.REINDEX_ENABLED}
            except httpx.HTTPError as e:
                logger.warning(f"[mc-pipeline] search copies: {safe_error(e)}")
                raise HTTPException(502, "The search index did not answer.")
    return await cached("search-copies", 10, load)


@router.get("/audit")
async def audit(_: str = Depends(viewer)) -> list[dict]:
    return await _read("pipeline_audit", {"select": "id,at,actor_name,action,detail", "order": "id.desc", "limit": "100"})


# ── Changing something ─────────────────────────────────────────────────────
async def _target(b: dict) -> dict:
    ids = b.get("ids")
    if ids is not None:
        if not isinstance(ids, list) or not ids or len(ids) > config.JOB_MAX_ROWS or not all(UUID.match(str(i)) for i in ids):
            raise HTTPException(422, f"select between 1 and {config.JOB_MAX_ROWS} candidates")
        return {"ids": list(dict.fromkeys(ids))}
    f = clean_filters(b.get("filters") or {})
    await resumes_ready(f)
    return {"filters": f}


@router.post("/jobs/preview")
async def job_preview(request: Request, _: str = Depends(viewer)) -> dict:
    """How many people, who is left out and why, and how long it may take."""
    b = await body_of(request)
    if b.get("action") == "reindex":
        s = jobs.clean_settings(b.get("settings") or {}, "reindex")
        if b.get("mode") not in ("in_place", "new_copy"):
            raise HTTPException(422, "choose how to rebuild")
        async with httpx.AsyncClient() as client:
            try:
                p = await reindex.plan(client, b["mode"])
            except httpx.HTTPError:
                raise HTTPException(502, "The search index did not answer.")
        will = p["people"] if b["mode"] == "new_copy" else min(p["people"], s["max_rows"])
        # two for reading and saving a step, one for the load check
        return {**p, "total": p["people"], "exact": False, "will_process": will, "settings": s, "minutes": round(will / s["rows_per_minute"], 2),
                "requests": -(-will // s["batch_size"]) * 3, "excluded": []}
    action, target, s = b.get("action"), await _target(b), jobs.clean_settings(b.get("settings") or {})
    if action not in jobs.ROW_ACTIONS:
        raise HTTPException(422, "nothing to preview for this action")
    if "ids" in target:
        total, exact, sample = len(target["ids"]), True, target["ids"][:200]
    else:
        c = await call("pipeline_count", {"f": target["filters"], "p_cap": exact_up_to(target["filters"])})
        total, exact = c["count"], c["exact"]
        sample = [r["id"] for r in await call("pipeline_list", {"f": target["filters"], "p_ids_only": True, "p_limit": 200})]
    excluded: list[dict] = []
    if action != "sync" and sample:
        async with httpx.AsyncClient() as client:
            masters = await jobs._master_ids(client, sample)
        missing = len(sample) - len(masters)
        if missing:
            excluded.append({"reason": "Not in master yet, so there is nothing to index", "count": missing, "of_sample": len(sample)})
    will = min(total, s["max_rows"])
    if total > will:
        excluded.append({"reason": f"Over the limit of {s['max_rows']} people for one job", "count": total - will, "of_sample": None})
    return {"total": total, "exact": exact, "will_process": will, "excluded": excluded, "settings": s,
            "minutes": round(will / s["rows_per_minute"], 2), "minutes_note": "at the chosen speed limit; the job can take longer",
            "requests": {"sync": will * 5, "index": 0, "verify": 0}[action] + -(-will // s["batch_size"]) * 6}


async def _reindex_target(b: dict, action: str, dry: bool) -> dict:
    """Typed confirmation, the server switch and every blocker are checked here, not only in the page."""
    if action == "switch_index":
        if b.get("to") not in ("new", "previous"):
            raise HTTPException(422, "choose a copy")
        target, word = {"to": b["to"]}, "SWITCH"
    else:
        if b.get("mode") not in ("in_place", "new_copy"):
            raise HTTPException(422, "choose how to rebuild")
        target, word = {"mode": b["mode"]}, "REINDEX"
        if dry:
            return target
    if not config.REINDEX_ENABLED:
        raise HTTPException(409, "Rebuilding the index is switched off on the server (MC_REINDEX_ENABLED).")
    if b.get("confirm") != word:
        raise HTTPException(422, f"Type {word} to confirm.")
    async with httpx.AsyncClient() as client:
        try:
            if action == "reindex":
                blockers = (await reindex.plan(client, b["mode"]))["blockers"]
            else:
                c = (await reindex.copies(client))[b["to"]]
                blockers = [] if c and c.get("ready") else ["There is no checked copy to move to."]
        except httpx.HTTPError:
            raise HTTPException(502, "The search index did not answer.")
    if blockers:
        raise HTTPException(409, " ".join(blockers))
    return target


@router.post("/jobs", status_code=201)
async def job_create(request: Request, user: str = Depends(changer)) -> dict:
    b = await body_of(request)
    action, dry = b.get("action"), b.get("dry_run") is not False     # a missing field can only ever start a dry run
    if action not in ACTIONS:
        raise HTTPException(422, "unknown action")
    if not config.JOBS_ENABLED:
        raise HTTPException(409, "Jobs are switched off on the server (MC_JOBS_ENABLED).")
    if action == "find_unsynced":
        f = clean_filters({"from": b.get("since")})
        if "from" not in f:
            raise HTTPException(422, "choose a start date")
        target = {"since": f"{f['from']}T00:00:00+05:30"}
    elif action == "inventory":
        target, dry = {}, False
    elif action in ("reindex", "switch_index"):
        target = await _reindex_target(b, action, dry)
        dry = dry and action == "reindex"
    else:
        target = await _target(b)
    key = str(b.get("key") or "")
    if not 8 <= len(key) <= 80:
        raise HTTPException(422, "a request key is required")
    r = await call("pipeline_job_create", {
        "p_action": action, "p_target": target, "p_settings": jobs.clean_settings(b.get("settings") or {}, action), "p_dry_run": dry,
        "p_actor": user, "p_actor_name": await _name(user), "p_key": key, "p_estimated": b.get("estimated")})
    clear_cache()
    if r.get("reason") == "already_active":
        raise HTTPException(409, "A job of this kind is already active. Wait for it, or cancel it first.")
    return r


@router.post("/jobs/{job_id}/{command}")
async def job_command(job_id: str, command: str, user: str = Depends(changer)) -> dict:
    if command not in ("pause", "resume", "cancel") or not UUID.match(job_id):
        raise HTTPException(422, "unknown command")
    r = await call("pipeline_job_command", {"p_job": job_id, "p_command": command, "p_actor": user, "p_actor_name": await _name(user)})
    clear_cache()
    if not r["ok"]:
        raise HTTPException(404 if r["reason"] == "not_found" else 409, {
            "not_found": "This job no longer exists.", "already_active": "Another job of this kind is active.",
            "not_possible": f"Not possible while the job is {r.get('status')}."}[r["reason"]])
    return r


@router.post("/search-copies/remove")
async def remove_copy(request: Request, user: str = Depends(changer)) -> dict:
    b = await body_of(request)
    if b.get("which") not in ("new", "previous") or b.get("confirm") != "REMOVE":
        raise HTTPException(422, "Type REMOVE to confirm.")
    if not config.REINDEX_ENABLED:
        raise HTTPException(409, "Rebuilding the index is switched off on the server (MC_REINDEX_ENABLED).")
    if await _read("pipeline_jobs", {"select": "id", "action": "in.(reindex,switch_index)", "limit": "1",
                                     "status": "in.(queued,running,pausing,paused,cancelling)"}):
        raise HTTPException(409, "A rebuild or a move is still active. Finish or cancel it first.")
    async with httpx.AsyncClient() as client:
        try:
            name = await reindex.discard(client, b["which"])
        except ValueError as e:
            raise HTTPException(409, str(e))
        except httpx.HTTPError:
            raise HTTPException(502, "The search index did not answer.")
        await insert(client, "pipeline_audit", {"actor": user, "actor_name": await _name(user), "action": "search_copy_removed", "detail": {"collection": name}})
    clear_cache()
    return {"removed": name}


@router.post("/retry")
async def retry(request: Request, user: str = Depends(changer)) -> dict:
    """Make failed work due again, with a fresh set of attempts. The live workers pick it up."""
    b = await body_of(request)
    stage, refs = b.get("stage"), b.get("refs")
    if stage not in ("master", "index"):
        raise HTTPException(422, "Only master and search index failures can be retried from here.")
    if refs is not None and (not isinstance(refs, list) or not all(UUID.match(str(i)) for i in refs)):
        raise HTTPException(422, "bad references")
    n = await call("pipeline_requeue_failures", {"p_stage": stage, "p_ids": refs, "p_limit": 1000})
    async with httpx.AsyncClient() as client:
        await insert(client, "pipeline_audit", {"actor": user, "actor_name": await _name(user), "action": "retry",
                                                "detail": {"stage": stage, "count": n}})
    clear_cache()
    active = config.SYNC_ENABLED if stage == "master" else indexer.loop_age_sec() is not None
    return {"queued": n, "worker_active": active}


@router.post("/switch")
async def switch(request: Request, user: str = Depends(changer)) -> dict:
    b = await body_of(request)
    if b.get("process") not in ("index", "index_catchup", "sync", "sync_history", "jobs") or not isinstance(b.get("on"), bool):
        raise HTTPException(422, "unknown switch")
    ok = await call("pipeline_set_switch", {"p_process": b["process"], "p_on": b["on"], "p_actor": user, "p_actor_name": await _name(user)})
    clear_cache()
    if not ok:
        raise HTTPException(503, "This switch is not installed yet.")
    return {"ok": True}
