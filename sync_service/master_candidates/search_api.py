"""
sync_service/master_candidates/search_api.py

FastAPI router mounted at /mc.
POST /mc/search      — takes the InternalFilters payload from useInternalSearch.ts
                        returns { profiles, total, page, per_page, facets, took_ms,
                        count_capped }. UNCHANGED behavior — profile_pic is
                        still the raw third-party photo URL, kept only for any
                        caller not yet migrated to /mc/search_v2.
POST /mc/search_v2   — identical filter/ranking/pagination to /mc/search (both
                        call _search_impl(); there is no duplicated search
                        logic to drift). The ONLY difference: profile_pic is a
                        same-origin proxy URL (/mc/avatar/<id>) instead of the
                        raw Naukri CDN URL, or null if there's no real photo.
GET  /mc/avatar/{id} — streams the candidate's photo bytes from our own
                        origin. Public (no auth — an <img src> can't carry an
                        Authorization header); the candidate UUID is opaque
                        and only obtainable by first authenticating through
                        one of the two search routes above.
GET  /mc/health      — collection stats

v8 CHANGE (anti-scraping detection & monitoring — backed by Supabase tables):
  • Profile viewing quota: rolling 24h limit on cumulative candidate profiles viewed (via DB).
  • Scraping detection heuristics: robotic zero-jitter timing, monotonic sequential page crawls.
  • Temporary account restriction: auto-enforces cooling-off penalty box in public.mc_user_restrictions.
  • Structured audit trail: asynchronously logs every query into public.mc_search_audit_logs.

v7 CHANGE: /mc/search and /mc/search_v2 share a per-user limit of 30 requests
per rolling minute. This is an in-process limit; counters reset on restart
and are not shared across service replicas.

v6 CHANGE (anti-scraping hardening — response shape and frontend data UNCHANGED):
  • Cache-Control: no-store on /mc/search and /mc/search_v2 responses.
  • user_id is logged on every search request (audit trail).
  • /mc/health now requires authentication.

v5 CHANGE: Boolean query planning layer (./search/) with must/nice skill semantics
and exact vs bounded keyword query planning.

v4 CHANGE: avatar photo proxy (/mc/avatar/{id}).
v3 CHANGE: total-count honesty + graceful overflow.
"""

import json as _json
import msgpack as _msgpack
import asyncio as _asyncio
import logging
import math as _math
import re as _re
import time as _time
import uuid
from collections import deque
import hashlib as _hashlib
import hmac as _hmac
import os as _os
from datetime import datetime, timedelta, timezone
from typing import Any, Optional
from urllib.parse import urljoin

import httpx
from fastapi import APIRouter, BackgroundTasks, Depends, Header, HTTPException, Request
from fastapi.responses import Response

from .config import (
    TYPESENSE_BASE, TS_HEADERS, TS_COLLECTION,
    SUPABASE_URL, SB_HEADERS, SUPABASE_REST, HTTP_TIMEOUT_SUPABASE,
    HTTP_TIMEOUT_TYPESENSE,
    PUBLIC_BASE_URL,
)
from .typesense_client import QUERY_BY, QUERY_BY_WEIGHTS, get_document
from .search import keyword_query, skill_logic
from .search.bucket_pagination import compute_bucket_slice
from .search.query_types import KeywordSyntaxError, SearchPlan
from .search.ranking import fetch_bounded_pool, fetch_direct_slice, rank_key, rank_key_bucket_b

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/mc", tags=["master_candidates"])

# Contacts never leave /mc/search — reveal (sourcexr-reveal) is the only
# contact source. contact_availability booleans + teaser still work since
# those read separate (non-excluded) boolean fields.
EXCLUDE_FIELDS = "emails_json,phones_json"

# Typesense's practical max per single request.
TYPESENSE_MAX_PER_PAGE = 250

# How deep EXACT nice-skill match-count ranking / keyword Tier-B union goes.
RERANK_POOL_HARD_CAP = 1000


class _UserSearchRateLimiter:
    def __init__(self, limit: int, window_seconds: int) -> None:
        self.limit = limit
        self.window_seconds = window_seconds
        self._requests: dict[str, deque[float]] = {}
        self._lock = _asyncio.Lock()

    async def check(self, user_id: str) -> None:
        now = _time.monotonic()
        cutoff = now - self.window_seconds

        async with self._lock:
            for account_id, timestamps in list(self._requests.items()):
                while timestamps and timestamps[0] <= cutoff:
                    timestamps.popleft()
                if not timestamps:
                    del self._requests[account_id]

            timestamps = self._requests.setdefault(user_id, deque())
            if len(timestamps) >= self.limit:
                retry_after = max(
                    1,
                    _math.ceil(timestamps[0] + self.window_seconds - now),
                )
                logger.warning(
                    "mc_search_rate_limited user_id=%s retry_after=%s",
                    user_id,
                    retry_after,
                )
                raise HTTPException(
                    status_code=429,
                    detail="Search request limit exceeded. Try again shortly.",
                    headers={"Retry-After": str(retry_after)},
                )

            timestamps.append(now)


_search_rate_limiter = _UserSearchRateLimiter(limit=30, window_seconds=60)


class _AntiScrapeValidator:
    """
    Prevents network-tab script replay & bulk pagination scraping.
    Requires:
      - X-Request-Timestamp: within +/- 60s of server time.
      - X-Request-Nonce: unique per request, consumed once (stored for 120s).
      - X-Request-Signature: HMAC-SHA256(timestamp + nonce + raw_body).
    Disabled in development/tests unless MC_REQUIRE_REQUEST_SIGNATURE=true.
    """
    def __init__(self, ttl_seconds: int = 120) -> None:
        self.ttl_seconds = ttl_seconds
        self._seen_nonces: dict[str, float] = {}
        self._lock = _asyncio.Lock()

    async def verify(self, request: Request, raw_body: bytes) -> None:
        secret = _os.environ.get("MC_REQUEST_SIGNING_SECRET")
        enforce = _os.environ.get("MC_REQUIRE_REQUEST_SIGNATURE", "false").lower() == "true"
        if not secret or not enforce:
            return  # opt-in safe: does not break existing calls until secret & flag are configured

        timestamp_str = request.headers.get("x-request-timestamp")
        nonce = request.headers.get("x-request-nonce")
        client_sig = request.headers.get("x-request-signature")

        if not timestamp_str or not nonce or not client_sig:
            raise HTTPException(
                status_code=403,
                detail="Request validation failed: missing verification tokens.",
            )

        try:
            ts = float(timestamp_str) / 1000.0 if len(timestamp_str) > 11 else float(timestamp_str)
        except ValueError:
            raise HTTPException(status_code=403, detail="Invalid request timestamp.")

        now = _time.time()
        if abs(now - ts) > 60:
            raise HTTPException(
                status_code=403,
                detail="Request expired. Please refresh your search.",
            )

        # Nonce deduplication (anti-replay)
        async with self._lock:
            cutoff = now - self.ttl_seconds
            for n, t in list(self._seen_nonces.items()):
                if t < cutoff:
                    del self._seen_nonces[n]
            if nonce in self._seen_nonces:
                raise HTTPException(
                    status_code=403,
                    detail="Duplicate request detected.",
                )
            self._seen_nonces[nonce] = now

        # HMAC signature check
        message = f"{timestamp_str}:{nonce}:".encode("utf-8") + raw_body
        expected_sig = _hmac.new(secret.encode("utf-8"), message, _hashlib.sha256).hexdigest()
        if not _hmac.compare_digest(expected_sig.lower(), client_sig.lower()):
            raise HTTPException(status_code=403, detail="Invalid request signature.")


_anti_scrape_validator = _AntiScrapeValidator()
MAX_SEARCH_OFFSET = 1000  # Max pagination depth to prevent bulk DB scraping


class _ScrapingDetectorAndLimiter:
    """
    LinkedIn-style anti-scraping detection, monitoring, and restriction engine.
    Backed by Supabase tables:
      - public.mc_user_restrictions: persistent account penalty box
      - public.mc_search_audit_logs: forensic audit trail and quota aggregation
    Detects:
      - Unusually large number of candidate profile views (24h rolling quota via DB)
      - Repeated automated profile requests (sequential page crawling, robotic timing)
      - High-frequency burst spikes
    Restricts:
      - Persists temporary restriction directly to mc_user_restrictions in Supabase
    """
    def __init__(
        self,
        daily_profile_limit: int = 1500,
        restriction_duration_seconds: int = 1800,
    ) -> None:
        self.daily_profile_limit = int(_os.environ.get("MC_MAX_PROFILES_PER_DAY", str(daily_profile_limit)))
        self.restriction_duration_seconds = int(_os.environ.get("MC_RESTRICTION_DURATION_SECONDS", str(restriction_duration_seconds)))

        self._lock = _asyncio.Lock()
        # In-memory sliding window for micro-burst & timing detection (last 6 requests per user)
        # user_id -> deque of (monotonic_timestamp, page_number)
        self._page_history: dict[str, deque[tuple[float, int]]] = {}

    async def check_restriction(self, user_id: str) -> None:
        """Blocks requests if the account is currently marked restricted in Supabase."""
        now_dt = datetime.now(timezone.utc)
        now_iso = now_dt.isoformat()
        try:
            async with httpx.AsyncClient() as client:
                r = await client.get(
                    f"{SUPABASE_REST}/mc_user_restrictions",
                    params={
                        "user_id": f"eq.{user_id}",
                        "is_restricted": "eq.true",
                        "restricted_until": f"gt.{now_iso}",
                        "select": "restricted_until,restriction_reason",
                    },
                    headers=SB_HEADERS,
                    timeout=HTTP_TIMEOUT_SUPABASE,
                )
            if r.status_code == 200:
                rows = r.json()
                if rows:
                    restriction = rows[0]
                    until_str = restriction.get("restricted_until")
                    try:
                        until_dt = datetime.fromisoformat(until_str.replace("Z", "+00:00"))
                        remaining_sec = max(1, _math.ceil((until_dt - now_dt).total_seconds()))
                    except Exception:
                        remaining_sec = self.restriction_duration_seconds

                    logger.warning(
                        "mc_search_blocked_restricted user_id=%s remaining_sec=%s reason=%s",
                        user_id, remaining_sec, restriction.get("restriction_reason")
                    )
                    raise HTTPException(
                        status_code=403,
                        detail=(
                            f"Profile viewing is temporarily restricted due to suspicious activity. "
                            f"Try again in {remaining_sec} seconds."
                        ),
                        headers={"Retry-After": str(remaining_sec)},
                    )
        except HTTPException:
            raise
        except Exception as e:
            logger.warning("mc_restriction_check_error user_id=%s err=%s", user_id, e)

    async def inspect_and_track(
        self, user_id: str, page: int, per_page: int
    ) -> tuple[int, list[str]]:
        now_mono = _time.monotonic()
        score = 0
        flags: list[str] = []

        # ── 1. Daily Profile Viewing Cap (Queried from Supabase) ───────────
        try:
            async with httpx.AsyncClient() as client:
                r = await client.post(
                    f"{SUPABASE_REST}/rpc/get_user_24h_profile_views",
                    headers=SB_HEADERS,
                    json={"p_user_id": user_id},
                    timeout=HTTP_TIMEOUT_SUPABASE,
                )
            if r.status_code == 200:
                total_viewed_24h = int(r.json() or 0)
                if total_viewed_24h + per_page > self.daily_profile_limit:
                    score += 100
                    flags.append("DAILY_PROFILE_LIMIT_EXCEEDED")
                    reason = (
                        f"Viewed unusually large number of profiles: "
                        f"{total_viewed_24h} profiles in 24h (cap={self.daily_profile_limit})."
                    )
                    await self.apply_restriction(
                        user_id=user_id,
                        duration_sec=self.restriction_duration_seconds,
                        reason=reason,
                        rule="PROFILE_VOLUME_CAP",
                    )
                    logger.warning("mc_scraping_detection user_id=%s flags=%s score=%s", user_id, flags, score)
                    raise HTTPException(
                        status_code=403,
                        detail="Daily candidate profile viewing limit reached. Profile search is temporarily restricted.",
                        headers={"Retry-After": str(self.restriction_duration_seconds)},
                    )
        except HTTPException:
            raise
        except Exception as e:
            logger.warning("mc_profile_quota_check_error user_id=%s err=%s", user_id, e)

        # ── 2. Sequential Pagination Crawling & Robotic Intervals ───────────
        async with self._lock:
            hist = self._page_history.setdefault(user_id, deque(maxlen=6))
            hist.append((now_mono, page))

            if len(hist) >= 5:
                # Monotonic sequence check: e.g. 1, 2, 3, 4, 5
                recent_pages = [p for _, p in list(hist)[-5:]]
                is_monotonic = all(
                    recent_pages[i] == recent_pages[i - 1] + 1
                    for i in range(1, len(recent_pages))
                )
                if is_monotonic:
                    score += 45
                    flags.append("MONOTONIC_SEQUENTIAL_CRAWL")

                # Timing intervals between consecutive requests
                intervals = [t2 - t1 for (t1, _), (t2, _) in zip(list(hist)[:-1], list(hist)[1:])]
                avg_interval = sum(intervals) / len(intervals)
                variance = sum((x - avg_interval) ** 2 for x in intervals) / len(intervals)
                std_dev = _math.sqrt(variance)

                # Robotic zero-jitter loop check: fast (<1.5s) and constant spacing (<0.20s std dev)
                if avg_interval < 1.5 and std_dev < 0.20:
                    score += 45
                    flags.append("ROBOTIC_ZERO_JITTER_INTERVAL")

                # Rapid burst volume check: 5 requests in < 2 seconds
                total_burst_time = hist[-1][0] - hist[0][0]
                if total_burst_time < 2.0:
                    score += 40
                    flags.append("HIGH_FREQUENCY_BURST")

        # ── 3. Evaluate Cumulative Suspicion Score ───────────────────────────
        if score >= 80:
            flag_str = ", ".join(flags)
            reason = f"Suspicious automated search pattern detected: {flag_str}"
            await self.apply_restriction(
                user_id=user_id,
                duration_sec=self.restriction_duration_seconds,
                reason=reason,
                rule="AUTOMATED_PATTERN_ABUSE",
            )
            logger.warning("mc_scraping_restricted user_id=%s score=%s flags=%s", user_id, score, flags)
            raise HTTPException(
                status_code=403,
                detail="Profile search temporarily restricted due to suspicious automated activity.",
                headers={"Retry-After": str(self.restriction_duration_seconds)},
            )

        return score, flags

    async def apply_restriction(
        self, user_id: str, duration_sec: int, reason: str, rule: str
    ) -> None:
        """Upserts a temporary restriction record into Supabase public.mc_user_restrictions."""
        now_dt = datetime.now(timezone.utc)
        until_dt = now_dt + timedelta(seconds=duration_sec)
        payload = {
            "user_id": user_id,
            "is_restricted": True,
            "restricted_until": until_dt.isoformat(),
            "restriction_reason": reason,
            "trigger_rule": rule,
            "updated_at": now_dt.isoformat(),
        }
        try:
            async with httpx.AsyncClient() as client:
                await client.post(
                    f"{SUPABASE_REST}/mc_user_restrictions",
                    headers={
                        **SB_HEADERS,
                        "Prefer": "resolution=merge-duplicates",
                    },
                    json=payload,
                    timeout=HTTP_TIMEOUT_SUPABASE,
                )
        except Exception as e:
            logger.error("mc_apply_restriction_failed user_id=%s err=%s", user_id, e)

    async def record_audit_log(
        self,
        user_id: str,
        ip_address: str,
        user_agent: str,
        page: int,
        per_page: int,
        candidates_returned: int,
        total_found: int,
        duration_ms: float,
        score: int,
        flags: list[str],
        filters: dict[str, Any],
    ) -> None:
        """Asynchronously inserts an audit row into Supabase public.mc_search_audit_logs."""
        payload = {
            "user_id": user_id,
            "route": "search_v2",
            "ip_address": ip_address,
            "user_agent": user_agent[:255] if user_agent else None,
            "page": page,
            "per_page": per_page,
            "candidates_returned": candidates_returned,
            "total_found": total_found,
            "search_duration_ms": round(duration_ms, 2),
            "query_filters": filters,
            "suspicion_score": score,
            "suspicion_flags": flags,
        }
        try:
            async with httpx.AsyncClient() as client:
                await client.post(
                    f"{SUPABASE_REST}/mc_search_audit_logs",
                    headers=SB_HEADERS,
                    json=payload,
                    timeout=HTTP_TIMEOUT_SUPABASE,
                )
        except Exception as e:
            logger.error("mc_record_audit_log_failed user_id=%s err=%s", user_id, e)

    async def unrestrict(self, user_id: str) -> bool:
        """Lifts restriction for a user in Supabase public.mc_user_restrictions."""
        now_iso = datetime.now(timezone.utc).isoformat()
        try:
            async with httpx.AsyncClient() as client:
                r = await client.patch(
                    f"{SUPABASE_REST}/mc_user_restrictions",
                    params={"user_id": f"eq.{user_id}"},
                    headers=SB_HEADERS,
                    json={"is_restricted": False, "updated_at": now_iso},
                    timeout=HTTP_TIMEOUT_SUPABASE,
                )
            return r.status_code in (200, 204)
        except Exception as e:
            logger.error("mc_unrestrict_failed user_id=%s err=%s", user_id, e)
            return False

    async def get_status(self) -> dict[str, Any]:
        """Fetches active restrictions and recent suspicious alerts directly from Supabase."""
        now_iso = datetime.now(timezone.utc).isoformat()
        active_restrictions: list[dict[str, Any]] = []
        recent_alerts: list[dict[str, Any]] = []

        try:
            async with httpx.AsyncClient() as client:
                # 1. Active restrictions
                r1 = await client.get(
                    f"{SUPABASE_REST}/mc_user_restrictions",
                    params={
                        "is_restricted": "eq.true",
                        "restricted_until": f"gt.{now_iso}",
                        "order": "updated_at.desc",
                        "limit": "50",
                    },
                    headers=SB_HEADERS,
                    timeout=HTTP_TIMEOUT_SUPABASE,
                )
                if r1.status_code == 200:
                    active_restrictions = r1.json() or []

                # 2. Recent alerts from audit log
                r2 = await client.get(
                    f"{SUPABASE_REST}/mc_search_audit_logs",
                    params={
                        "suspicion_score": "gte.80",
                        "order": "created_at.desc",
                        "limit": "50",
                    },
                    headers=SB_HEADERS,
                    timeout=HTTP_TIMEOUT_SUPABASE,
                )
                if r2.status_code == 200:
                    recent_alerts = r2.json() or []
        except Exception as e:
            logger.error("mc_get_status_failed err=%s", e)

        return {
            "daily_profile_limit": self.daily_profile_limit,
            "restriction_duration_seconds": self.restriction_duration_seconds,
            "active_restrictions_count": len(active_restrictions),
            "restricted_users": active_restrictions,
            "recent_alerts": recent_alerts,
        }


_scraping_detector = _ScrapingDetectorAndLimiter()


def _escape(v: str) -> str:
    """Escape a value for filter_by. Backtick-wrap and escape backticks."""
    return "`" + v.replace("`", "\\`") + "`"


def _filter_any(field: str, values: list[str]) -> str | None:
    if not values:
        return None
    return f"{field}:=[" + ",".join(_escape(v) for v in values) + "]"


def _parse_years_bucket(v: Any) -> tuple[Optional[int], Optional[int]]:
    """
    'yearsExperience' arrives as the bucket string the sidebar sends
    (e.g. "0_1", "3_5", "10"), matching YEARS_OPTIONS in
    SourceXRSearchSidebar.tsx. Returns (min_years, max_years); "10" (10+
    years) has no upper bound.
    """
    if not v or not isinstance(v, str):
        return None, None
    if v == "10":
        return 10, None
    m = _re.match(r"^(\d+)_(\d+)$", v)
    if not m:
        return None, None
    return int(m.group(1)), int(m.group(2))


# Day-range boundaries for the Activity filter, matching ACTIVITY_OPTIONS in
# SourceXRSearchSidebar.tsx exactly (Fresh/Active/Recent/Aging/Stale).
ACTIVITY_DAY_RANGES: dict[str, tuple[int, Optional[int]]] = {
    "Fresh":  (0, 14),
    "Active": (15, 30),
    "Recent": (31, 45),
    "OpenToWork": (0, 90),
    "Aging":  (46, 60),
    "Stale":  (60, None),
}


def _activity_filter(category: Any) -> Optional[str]:
    """
    Real backend predicate for the Activity filter. Filters on
    last_active_date_ts (int64, already live in the Typesense collection).
    Bounds are inclusive day counts converted to a unix-seconds window
    measured back from "now"; a smaller day count means more recent, i.e.
    a larger timestamp, hence the swapped comparison directions vs. the
    day range itself.
    """
    if not category or category not in ACTIVITY_DAY_RANGES:
        return None
    days_min, days_max = ACTIVITY_DAY_RANGES[category]
    now = int(_time.time())
    ts_upper = now - (days_min * 86400)
    parts = [f"last_active_date_ts:<={ts_upper}"]
    if days_max is not None:
        ts_lower = now - (days_max * 86400)
        parts.append(f"last_active_date_ts:>={ts_lower}")
    return " && ".join(parts)


def _build_other_hard_filters(f: dict[str, Any]) -> str:
    """
    Everything EXCEPT skills (must/nice/exclude, owned by skill_logic.py)
    and keyword (owned by keyword_query.py): titles, employer, location,
    education, experience, activity, contact, full-profile.
    """
    parts: list[str] = []

    titles = f.get("titles") or []
    include_past = bool(f.get("includePastTitles"))
    if titles:
        if include_past:
            parts.append(
                f"(title:=[{','.join(_escape(t) for t in titles)}] || "
                f"all_titles:=[{','.join(_escape(t) for t in titles)}])"
            )
        else:
            parts.append(f"title:=[{','.join(_escape(t) for t in titles)}]")

    employers = f.get("currentEmployer") or []
    any_emp   = bool(f.get("anyEmployer"))
    if employers:
        if any_emp:
            parts.append(
                f"(current_employer:=[{','.join(_escape(e) for e in employers)}] || "
                f"all_employers:=[{','.join(_escape(e) for e in employers)}])"
            )
        else:
            parts.append(f"current_employer:=[{','.join(_escape(e) for e in employers)}]")

    # Past title / past employer.
    if p := _filter_any("all_titles", f.get("previousTitle") or []):
        parts.append(p)
    if p := _filter_any("all_employers", f.get("previousEmployer") or []):
        parts.append(p)

    if p := _filter_any("location", f.get("locations") or []):
        parts.append(p)

    if p := _filter_any("schools", f.get("school") or []):
        parts.append(p)
    if p := _filter_any("degrees", f.get("degree") or []):
        parts.append(p)
    if p := _filter_any("fields_of_study", f.get("major") or []):
        parts.append(p)

    # Enterprise filter dimensions
    if p := _filter_any("industry", f.get("industries") or []):
        parts.append(p)
    if p := _filter_any("job_function", f.get("jobFunctions") or []):
        parts.append(p)
    if p := _filter_any("functional_area", f.get("functionalAreas") or []):
        parts.append(p)
    if p := _filter_any("company_industry", f.get("companyIndustries") or []):
        parts.append(p)
    if p := _filter_any("seniority", f.get("seniorities") or []):
        parts.append(p)
    if p := _filter_any("languages_filter", f.get("languages") or []):
        parts.append(p)

    # Experience
    y_min, y_max = _parse_years_bucket(f.get("yearsExperience"))
    for _key, _set in (("yearsMin", "min"), ("yearsMax", "max")):
        _raw = f.get(_key)
        if _raw is None or _raw == "":
            continue
        try:
            _val = int(_raw)
        except (TypeError, ValueError):
            continue
        if _set == "min":
            y_min = _val
        else:
            y_max = _val

    if y_min is not None:
        parts.append(f"total_experience_months:>={y_min*12}")
    if y_max is not None:
        parts.append(f"total_experience_months:<={y_max*12}")

    if p := _activity_filter(f.get("activityCategory")):
        parts.append(p)

    if f.get("hasContactOnly"):
        parts.append("has_contact:=true")
    if f.get("fullProfileOnly"):
        parts.append("has_full_profile:=true")

    return " && ".join(parts) if parts else ""


def _build_search_plan(filters: dict[str, Any]) -> SearchPlan:
    """Raises KeywordSyntaxError for a malformed `keyword` Boolean expression."""
    skills = skill_logic.extract_skill_chips(filters)
    keyword_ast = keyword_query.parse(filters.get("keyword") or "")
    return SearchPlan(
        keyword_ast=keyword_ast,
        skills=skills,
        inclusion_filter_by=skill_logic.build_inclusion_filter(skills) or "",
        exclude_filter_by=skill_logic.build_exclude_filter(skills) or "",
        other_hard_filter_by=_build_other_hard_filters(filters),
    )


def _combined_filter_by(plan: SearchPlan) -> str:
    inclusion = f"({plan.inclusion_filter_by})" if plan.inclusion_filter_by else ""
    return " && ".join(
        p for p in [inclusion, plan.exclude_filter_by, plan.other_hard_filter_by] if p
    )


def _bucket_filter(inclusion: str | None, plan: SearchPlan) -> str:
    parts = [f"({inclusion})"] if inclusion else []
    if plan.exclude_filter_by:
        parts.append(plan.exclude_filter_by)
    if plan.other_hard_filter_by:
        parts.append(plan.other_hard_filter_by)
    return " && ".join(parts)


async def _count_only(params: dict[str, Any]) -> int:
    data = await _ts_search({**params, "page": 1, "per_page": 1})
    return data.get("found", 0)


def _loads(s: Any) -> list:
    if not s:
        return []
    try:
        v = _json.loads(s)
        return v if isinstance(v, list) else []
    except Exception:
        return []


def _period(e: dict) -> str:
    sy = e.get("start_date_year") or ""
    if e.get("is_current"):
        return f"{sy} - now" if sy else ""
    ey = e.get("end_date_year") or ""
    return f"{sy} - {ey}" if (sy or ey) else ""


def _is_real_photo(url: str | None) -> bool:
    return bool(url) and "defaultAvatar" not in url


def _avatar_url(candidate_id: str) -> str:
    return f"{PUBLIC_BASE_URL}/mc/avatar/{candidate_id}"


def _to_rr_profile(hit: dict[str, Any], avatar_proxy: bool) -> dict[str, Any]:
    d = hit.get("document", {})

    experience = _loads(d.get("experience_json"))
    education  = _loads(d.get("education_json"))
    certs      = _loads(d.get("certifications_json"))
    raw_emails = _loads(d.get("emails_json"))
    raw_phones = _loads(d.get("phones_json"))

    emails = [{
        "email":      e.get("value") or "",
        "type":       "work" if e.get("type") == "work" else "personal",
        "smtp_valid": "valid" if e.get("verified") else None,
        "grade":      None,
        "is_primary": i == 0,
    } for i, e in enumerate(raw_emails) if isinstance(e, dict) and e.get("value")]

    phones = [{
        "number":      p.get("value") or "",
        "type":        p.get("type") or "mobile",
        "validity":    "valid" if p.get("verified") else "unknown",
        "recommended": i == 0,
        "is_primary":  i == 0,
    } for i, p in enumerate(raw_phones) if isinstance(p, dict) and p.get("value")]

    job_history = [{
        "title":        e.get("title") or "",
        "company_name": e.get("company_name") or "",
        "company":      e.get("company_name") or "",
        "is_current":   bool(e.get("is_current")),
        "summary":      e.get("summary"),
        "period":       _period(e),
    } for e in experience if isinstance(e, dict)]

    education_out = [{
        "institution": e.get("school_name") or "",
        "school":      e.get("school_name") or "",
        "degree":      e.get("degree") or "",
        "field":       e.get("field_of_study") or "",
        "major":       e.get("field_of_study") or "",
        "start_date_year": e.get("start_date_year"),
        "end_date_year":   e.get("end_date_year"),
        "period":      f"{e.get('start_date_year') or ''} - {e.get('end_date_year') or ''}"
                       if (e.get("start_date_year") or e.get("end_date_year")) else "",
    } for e in education if isinstance(e, dict)]

    contact_avail = {
        "personal_email": bool(d.get("contact_personal_email")) or len(emails) > 0,
        "phone":          bool(d.get("contact_phone")) or len(phones) > 0,
        "work_email":     any(e["type"] == "work" for e in emails),
    }

    return {
        "id":               d["id"],
        "status":           "complete",
        "name":             d.get("full_name") or "",
        "current_title":    d.get("title") or "",
        "current_employer": d.get("current_employer") or "",
        "location":         d.get("location") or "",
        "country_code":     d.get("country") or "",
        "linkedin_url":     d.get("linkedin_url"),
        "profile_pic": (
            _avatar_url(d["id"]) if _is_real_photo(d.get("profile_picture_url")) else None
        ) if avatar_proxy else d.get("profile_picture_url"),
        "connections":      d.get("followers"),

        "experience_display":      d.get("experience_display"),
        "current_ctc_lacs":        d.get("current_ctc_lacs"),
        "expected_ctc_lacs":       d.get("expected_ctc_lacs"),
        "current_ctc_display":     d.get("current_ctc_display"),
        "notice_period_days":      d.get("notice_period_days"),
        "notice_period_display":   d.get("notice_period_display"),
        "preferred_locations":     d.get("preferred_locations") or [],
        "last_active_date":        d.get("last_active_date"),
        "seniority":               d.get("seniority"),
        "headline":                d.get("headline"),
        "summary":                 d.get("summary_full") or d.get("summary_short"),
        "languages":               d.get("languages") or [],
        "total_experience_months": d.get("total_experience_months"),
        "has_full_profile":        bool(d.get("has_full_profile")),
        "contact_availability":    contact_avail,
        "certifications":          certs,

        "teaser": {
            "emails":              ["available"] if contact_avail["personal_email"] else [],
            "personal_emails":     ["available"] if contact_avail["personal_email"] else [],
            "professional_emails": ["available"] if contact_avail["work_email"] else [],
            "phones":              [{"number": "available", "is_premium": False}]
                                   if contact_avail["phone"] else [],
        },

        "_skills":     d.get("skills") or [],
        "_jobHistory": job_history,
        "_education":  education_out,
        "_allEmails":  emails,
        "_allPhones":  phones,
        "_enriched":   len(emails) > 0 or len(phones) > 0,
        "_is_cached":  True,
        "_provider":   "internal",
        "_internal": {
            "masterId":           d["id"],
            "experienceDisplay":  d.get("experience_display"),
            "totalExpMonths":     d.get("total_experience_months"),
            "currentCtcLacs":     d.get("current_ctc_lacs"),
            "expectedCtcLacs":    d.get("expected_ctc_lacs"),
            "ctcDisplay":         d.get("current_ctc_display"),
            "noticePeriodDays":   d.get("notice_period_days"),
            "noticeDisplay":      d.get("notice_period_display"),
            "hasFullProfile":     bool(d.get("has_full_profile")),
            "preferredLocations": d.get("preferred_locations") or [],
            "seniority":          d.get("seniority"),
            "headline":           d.get("headline"),
            "summary":            d.get("summary_full") or d.get("summary_short"),
            "lastActiveDate":     d.get("last_active_date"),
            "languages":          d.get("languages") or [],
        },
        "_score": hit.get("text_match"),
    }


async def require_user(authorization: str | None = Header(None)) -> str:
    """Verify the Supabase JWT and return the authenticated user ID."""

    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(
            status_code=401,
            detail="missing bearer token",
        )

    token = authorization[len("Bearer "):]

    async with httpx.AsyncClient() as client:
        r = await client.get(
            f"{SUPABASE_URL}/auth/v1/user",
            headers={
                "apikey": SB_HEADERS["apikey"],
                "Authorization": f"Bearer {token}",
            },
            timeout=10.0,
        )

    if r.status_code != 200:
        raise HTTPException(
            status_code=401,
            detail="invalid token",
        )

    try:
        user_data = r.json()
    except ValueError:
        raise HTTPException(
            status_code=401,
            detail="invalid authentication response",
        )

    user_id = user_data.get("id") if isinstance(user_data, dict) else None

    if not isinstance(user_id, str) or not user_id.strip():
        raise HTTPException(
            status_code=401,
            detail="authenticated user ID missing",
        )

    return user_id


async def _ts_search(ts_params: dict[str, Any]) -> dict[str, Any]:
    async with httpx.AsyncClient() as client:
        r = await client.get(
            f"{TYPESENSE_BASE}/collections/{TS_COLLECTION}/documents/search",
            headers=TS_HEADERS, params=ts_params, timeout=HTTP_TIMEOUT_TYPESENSE,
        )
    if r.status_code >= 400:
        logger.warning(f"typesense search failed: {r.status_code} {r.text[:400]}")
        raise HTTPException(status_code=502, detail="search backend error")
    return r.json()


def _log_search(plan: SearchPlan, filter_by: str, q: str, tier: str,
                 found: int, took_ms: Optional[float], capped: bool,
                 total_ms: float) -> None:
    """Structured, non-PII debug log. Never logs candidate names/contacts/resumes."""
    logger.info(
        "mc_search "
        f"must_count={len(plan.skills.must)} nice_count={len(plan.skills.nice)} "
        f"exclude_count={len(plan.skills.exclude)} keyword_tier={tier} "
        f"q={q!r} filter_by={filter_by!r} typesense_found={found} "
        f"typesense_search_ms={took_ms} count_capped={capped} "
        f"backend_total_ms={total_ms:.1f}"
    )


async def _search_two_bucket(
    plan: SearchPlan, page: int, per_page: int, base_params: dict[str, Any],
    tier: str, exact_q: Optional[str],
) -> tuple[list[dict], int, bool, Optional[float]]:
    q = exact_q if tier == "A" else "*"
    common_params = {**base_params, "q": q}
    if tier == "A":
        common_params["drop_tokens_threshold"] = 0

    filter_a = _bucket_filter(skill_logic.build_must_complete_filter(plan.skills), plan)
    filter_b = _bucket_filter(skill_logic.build_bucket_b_inclusion_filter(plan.skills), plan)

    params_a = {**common_params, "filter_by": filter_a}
    params_b = {**common_params, "filter_by": filter_b}

    needed_a = page * per_page
    hits_a_pool, found_a, _facets_a, took_ms = await fetch_bounded_pool(
        _ts_search, params_a, needed_a, RERANK_POOL_HARD_CAP, TYPESENSE_MAX_PER_PAGE,
    )

    slice_ = compute_bucket_slice(page, per_page, found_a)
    capped = False

    hits_a: list[dict] = []
    if slice_.needs_a:
        if needed_a <= RERANK_POOL_HARD_CAP:
            ranked_a = sorted(hits_a_pool, key=lambda h: rank_key(h, plan.skills.nice))
            hits_a = ranked_a[slice_.a_offset: slice_.a_offset + slice_.a_limit]
        else:
            hits_a, _ = await fetch_direct_slice(
                _ts_search, params_a, "last_active_date_ts:desc,data_freshness_ts:desc",
                slice_.a_offset, slice_.a_limit,
            )
            capped = True

    found_b = await _count_only(params_b)

    hits_b: list[dict] = []
    if slice_.needs_b:
        needed_b = slice_.b_offset + slice_.b_limit
        if needed_b <= RERANK_POOL_HARD_CAP:
            hits_b_pool, _found_b_pool, _facets_b, _took_b = await fetch_bounded_pool(
                _ts_search, params_b, needed_b, RERANK_POOL_HARD_CAP, TYPESENSE_MAX_PER_PAGE,
            )
            ranked_b = sorted(
                hits_b_pool,
                key=lambda h: rank_key_bucket_b(h, plan.skills.must, plan.skills.nice),
            )
            hits_b = ranked_b[slice_.b_offset: slice_.b_offset + slice_.b_limit]
        else:
            hits_b, _ = await fetch_direct_slice(
                _ts_search, params_b, "last_active_date_ts:desc,data_freshness_ts:desc",
                slice_.b_offset, slice_.b_limit,
            )
            capped = True

    logger.info(
        f"mc_search_bucket bucket_a_count={found_a} bucket_b_count={found_b} "
        f"page={page} per_page={per_page} count_capped={capped}"
    )
    return hits_a + hits_b, found_a + found_b, capped, took_ms


async def _search_impl(payload: dict[str, Any], avatar_proxy: bool) -> dict[str, Any]:
    start_time = _time.monotonic()

    # ── ids lookup short-circuit — job-sourcing card hydration ────────────
    ids = [str(i) for i in (payload.get("ids") or []) if i][:100]
    if ids:
        ts_params = {
            "q":              "*",
            "query_by":       QUERY_BY,
            "filter_by":      "id:=[" + ",".join(_escape(i) for i in ids) + "]",
            "per_page":       len(ids),
            "page":           1,
            "exclude_fields": EXCLUDE_FIELDS,
        }
        data = await _ts_search(ts_params)
        return {
            "profiles":     [_to_rr_profile(h, avatar_proxy) for h in (data.get("hits") or [])],
            "total":        data.get("found", 0),
            "page":         1,
            "per_page":     len(ids),
            "facets":       [],
            "took_ms":      data.get("search_time_ms"),
            "count_capped": False,
        }

    filters: dict[str, Any] = payload.get("filters") or {}
    page = max(1, int(payload.get("page", 1)))
    per_page = min(50, max(1, int(payload.get("per_page", 25))))

    if (page - 1) * per_page >= MAX_SEARCH_OFFSET:
        raise HTTPException(
            status_code=400,
            detail="Pagination limit reached. Please refine your search filters.",
        )

    try:
        plan = _build_search_plan(filters)
    except KeywordSyntaxError as e:
        raise HTTPException(status_code=400, detail=f"invalid keyword expression: {e}")

    filter_by = _combined_filter_by(plan)
    tier, exact_q = keyword_query.plan_keyword(plan.keyword_ast)

    base_params: dict[str, Any] = {
        "query_by":         QUERY_BY,
        "query_by_weights": QUERY_BY_WEIGHTS,
        "num_typos":        "2,1,0,0,0,0,0,0,0,0,0,0",
        "prioritize_exact_match": "true",
        "facet_by":         "has_full_profile,has_contact,sources,seniority,country,primary_source",
        "max_facet_values": "10",
        "highlight_fields": "full_name,title,skills_text",
        "exclude_fields":   EXCLUDE_FIELDS,
    }

    if plan.skills.must and plan.skills.nice and tier != "B":
        hits, found, capped, took_ms = await _search_two_bucket(
            plan, page, per_page, base_params, tier, exact_q,
        )
        _log_search(plan, filter_by, exact_q if tier == "A" else "*", tier, found, took_ms,
                    capped, (_time.monotonic() - start_time) * 1000)
        return {
            "profiles":     [_to_rr_profile(h, avatar_proxy) for h in hits],
            "total":        found,
            "page":         page,
            "per_page":     per_page,
            "facets":       [],
            "took_ms":      took_ms,
            "count_capped": capped,
        }

    nice_ranking_is_meaningful = bool(plan.skills.nice) and (
        len(plan.skills.nice) > 1 or bool(plan.skills.must)
    )
    needs_pool = nice_ranking_is_meaningful or tier == "B"

    if not needs_pool:
        q = exact_q if tier == "A" else "*"
        ts_params = {
            **base_params, "q": q, "page": page, "per_page": per_page,
            "sort_by": ("_text_match:desc,last_active_date_ts:desc,data_freshness_ts:desc"
                        if q != "*" else "last_active_date_ts:desc,data_freshness_ts:desc"),
        }
        if tier == "A":
            ts_params["drop_tokens_threshold"] = 0
        if filter_by:
            ts_params["filter_by"] = filter_by
        data = await _ts_search(ts_params)
        found = data.get("found", 0)
        _log_search(plan, filter_by, q, tier, found, data.get("search_time_ms"),
                    False, (_time.monotonic() - start_time) * 1000)
        return {
            "profiles":     [_to_rr_profile(h, avatar_proxy) for h in (data.get("hits") or [])],
            "total":        found,
            "page":         page,
            "per_page":     per_page,
            "facets":       data.get("facet_counts", []),
            "took_ms":      data.get("search_time_ms"),
            "count_capped": False,
        }

    if tier == "B":
        bound_result = await keyword_query.evaluate_bounded(
            plan.keyword_ast,
            ts_search=_ts_search,
            base_params=base_params,
            structured_filter_by=filter_by,
            pool_cap=RERANK_POOL_HARD_CAP,
            page_size=TYPESENSE_MAX_PER_PAGE,
        )
        hits, found, capped = bound_result.hits, bound_result.total, bound_result.capped
        took_ms = None
    else:
        q = exact_q if tier == "A" else "*"
        pool_params = {**base_params, "q": q}
        if tier == "A":
            pool_params["drop_tokens_threshold"] = 0
        if filter_by:
            pool_params["filter_by"] = filter_by

        needed = page * per_page
        if needed <= RERANK_POOL_HARD_CAP:
            hits, found, facets, took_ms = await fetch_bounded_pool(
                _ts_search, pool_params, needed, RERANK_POOL_HARD_CAP, TYPESENSE_MAX_PER_PAGE,
            )
            capped = found > RERANK_POOL_HARD_CAP
        else:
            direct_params = {
                **pool_params, "page": page, "per_page": per_page,
                "sort_by": "last_active_date_ts:desc,data_freshness_ts:desc",
            }
            data = await _ts_search(direct_params)
            found = data.get("found", 0)
            _log_search(plan, filter_by, q, tier, found, data.get("search_time_ms"),
                        True, (_time.monotonic() - start_time) * 1000)
            return {
                "profiles":     [_to_rr_profile(h, avatar_proxy) for h in (data.get("hits") or [])],
                "total":        found,
                "page":         page,
                "per_page":     per_page,
                "facets":       data.get("facet_counts", []),
                "took_ms":      data.get("search_time_ms"),
                "count_capped": True,
            }

    hits_sorted = sorted(hits, key=lambda h: rank_key(h, plan.skills.nice))
    page_hits = hits_sorted[(page - 1) * per_page: page * per_page]

    log_q = exact_q if tier == "A" else (filters.get("keyword") or "*") if tier == "B" else "*"
    _log_search(plan, filter_by, log_q, tier, found, took_ms, capped,
                (_time.monotonic() - start_time) * 1000)
    return {
        "profiles":     [_to_rr_profile(h, avatar_proxy) for h in page_hits],
        "total":        found,
        "page":         page,
        "per_page":     per_page,
        "facets":       [],
        "took_ms":      took_ms,
        "count_capped": capped,
    }


async def _read_search_payload(request: Request) -> dict[str, Any]:
    """Parse and validate a candidate-search request body."""

    raw_body = await request.body()
    await _anti_scrape_validator.verify(request, raw_body)

    try:
        payload = _json.loads(raw_body) if raw_body else {}
    except (ValueError, UnicodeDecodeError):
        raise HTTPException(
            status_code=400,
            detail="Request body must contain valid JSON",
        )

    if not isinstance(payload, dict):
        raise HTTPException(
            status_code=400,
            detail="Request body must be a JSON object",
        )

    filters = payload.get("filters")
    if filters is not None and not isinstance(filters, dict):
        raise HTTPException(
            status_code=400,
            detail="'filters' must be a JSON object",
        )

    for field, default in (("page", 1), ("per_page", 25)):
        value = payload.get(field, default)

        # Reject booleans, floats, and other non-integer values.
        if isinstance(value, bool) or not isinstance(value, int):
            raise HTTPException(
                status_code=400,
                detail=f"'{field}' must be an integer",
            )

        if value < 1:
            raise HTTPException(
                status_code=400,
                detail=f"'{field}' must be greater than or equal to 1",
            )

    return payload


def _format_search_response(request: Request, response: Response, result: dict[str, Any]) -> Any:
    response.headers["Vary"] = "Accept"
    accept = request.headers.get("accept", "")
    if "application/msgpack" in accept or "application/x-msgpack" in accept:
        packed = _msgpack.packb(result, use_bin_type=True, default=str)
        return Response(content=packed, media_type="application/msgpack", headers=dict(response.headers))
    return result


@router.post("/search")
async def search(
    request: Request,
    response: Response,
    background_tasks: BackgroundTasks,
    user_id: str = Depends(require_user),
) -> Any:
    response.headers["Cache-Control"] = "no-store"
    logger.info(f"mc_search_request route=search user_id={user_id}")
    await _scraping_detector.check_restriction(user_id)
    await _search_rate_limiter.check(user_id)
    payload = await _read_search_payload(request)
    result = await _search_impl(payload, avatar_proxy=False)
    return _format_search_response(request, response, result)


@router.post("/search_v2")
async def search_v2(
    request: Request,
    response: Response,
    background_tasks: BackgroundTasks,
    user_id: str = Depends(require_user),
) -> Any:
    """
    Identical filter/ranking/pagination behavior to /mc/search — both call
    _search_impl, so there is no duplicated search logic to drift out of sync.
    The ONLY difference is avatar_proxy=True, which changes exactly one field
    inside _to_rr_profile: profile_pic becomes a same-origin proxy URL
    (/mc/avatar/<id>) instead of the raw third-party photo URL.
    Supports binary msgpack via Accept: application/msgpack.
    """
    response.headers["Cache-Control"] = "no-store"
    logger.info(f"mc_search_request route=search_v2 user_id={user_id}")
    await _scraping_detector.check_restriction(user_id)
    await _search_rate_limiter.check(user_id)
    payload = await _read_search_payload(request)
    page = int(payload.get("page", 1))
    per_page = int(payload.get("per_page", 25))
    filters = payload.get("filters") or {}

    score, flags = await _scraping_detector.inspect_and_track(user_id, page, per_page)
    start_time = _time.monotonic()
    result = await _search_impl(payload, avatar_proxy=True)
    duration_ms = (_time.monotonic() - start_time) * 1000
    client_ip = request.client.host if request.client else "unknown"
    user_agent = request.headers.get("user-agent", "")
    returned_count = len(result.get("profiles", []))
    total_found = result.get("total", 0)

    logger.info(
        f"mc_search_audit route=search_v2 user_id={user_id} ip={client_ip} "
        f"page={page} per_page={per_page} returned={returned_count} total_found={total_found} "
        f"score={score} flags={flags} took_ms={duration_ms:.1f}"
    )

    # Asynchronous non-blocking audit logging to Supabase
    background_tasks.add_task(
        _scraping_detector.record_audit_log,
        user_id=user_id,
        ip_address=client_ip,
        user_agent=user_agent,
        page=page,
        per_page=per_page,
        candidates_returned=returned_count,
        total_found=total_found,
        duration_ms=duration_ms,
        score=score,
        flags=flags,
        filters=filters,
    )

    return _format_search_response(request, response, result)


# ── Avatar proxy ─────────────────────────────────────────────────────────
# GET /mc/avatar/{candidate_id} — streams the candidate's photo bytes from
# our own origin so the browser never sees or requests the raw Naukri CDN
# URL. Public (no Depends(require_user)): an <img src> request can't carry
# an Authorization header, and the candidate UUID is opaque — obtaining one
# requires first authenticating through /mc/search or /mc/search_v2.

_ALLOWED_PHOTO_HOSTS = {"p.naukri.com", "static.naukimg.com"}
_ALLOWED_PHOTO_CONTENT_TYPES = {"image/jpeg", "image/png", "image/webp"}
_MAX_AVATAR_BYTES = 2 * 1024 * 1024          # real Naukri headshots are ~4 KB
_MAX_PHOTO_REDIRECTS = 3
_UPSTREAM_HEADERS = {
    "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/151.0.0.0 Safari/537.36",
    "accept": "image/avif,image/webp,image/apng,image/svg+xml,image/*,*/*;q=0.8",
}


def _is_allowed_photo_host(url: str) -> bool:
    try:
        parsed = httpx.URL(url)
    except Exception:
        return False
    return parsed.scheme == "https" and parsed.host in _ALLOWED_PHOTO_HOSTS


async def _fetch_avatar_bytes(client: httpx.AsyncClient, start_url: str) -> tuple[bytes, str] | None:
    current = start_url
    for hop in range(_MAX_PHOTO_REDIRECTS + 1):
        if not _is_allowed_photo_host(current):
            logger.warning(f"[mc-avatar] blocked non-allowlisted host at hop {hop}")
            return None

        try:
            async with client.stream(
                "GET", current, headers=_UPSTREAM_HEADERS,
                follow_redirects=False, timeout=10.0,
            ) as resp:
                if resp.status_code in (301, 302, 303, 307, 308):
                    location = resp.headers.get("location")
                    if not location:
                        return None
                    current = urljoin(current, location)
                    continue

                if resp.status_code != 200:
                    return None

                content_type = resp.headers.get("content-type", "").split(";")[0].strip().lower()
                if content_type not in _ALLOWED_PHOTO_CONTENT_TYPES:
                    return None

                declared_len = resp.headers.get("content-length")
                if declared_len and declared_len.isdigit() and int(declared_len) > _MAX_AVATAR_BYTES:
                    return None

                chunks = bytearray()
                async for chunk in resp.aiter_bytes():
                    chunks.extend(chunk)
                    if len(chunks) > _MAX_AVATAR_BYTES:
                        return None     # abort mid-stream — never buffer past the cap
                if not chunks:
                    return None
                return bytes(chunks), content_type
        except httpx.HTTPError as e:
            logger.warning(f"[mc-avatar] upstream fetch failed: {e}")
            return None

    logger.warning("[mc-avatar] too many redirects")
    return None


@router.get("/avatar/{candidate_id}")
async def avatar(candidate_id: str) -> Response:
    try:
        uuid.UUID(candidate_id)
    except ValueError:
        return Response(status_code=400)

    async with httpx.AsyncClient() as client:
        doc = await get_document(client, candidate_id)
        if not doc:
            return Response(status_code=204)

        photo_url = doc.get("profile_picture_url")
        if not _is_real_photo(photo_url):
            return Response(status_code=204)

        fetched = await _fetch_avatar_bytes(client, photo_url)

    if fetched is None:
        return Response(status_code=204)

    body, content_type = fetched
    return Response(
        content=body,
        media_type=content_type,
        headers={
            "Cache-Control": "public, max-age=604800, immutable",
            "X-Content-Type-Options": "nosniff",
        },
    )


@router.get("/health")
async def health(user_id: str = Depends(require_user)) -> dict[str, Any]:
    async with httpx.AsyncClient() as client:
        r = await client.get(
            f"{TYPESENSE_BASE}/collections/{TS_COLLECTION}",
            headers=TS_HEADERS, timeout=HTTP_TIMEOUT_TYPESENSE,
        )
    if r.status_code == 404:
        return {"collection": None, "status": "missing"}
    r.raise_for_status()
    body = r.json()
    return {
        "collection":       TS_COLLECTION,
        "num_documents":    body.get("num_documents"),
        "num_memory_bytes": body.get("num_memory_bytes"),
    }
