"""
sync_service/master_candidates/pipeline/explain.py

Turns stored states into sentences for people who do not know the system, and
compares the same person across the three stores. Pure functions, no I/O.
"""
import json
import re
from typing import Any

LOGIN = re.compile(r"session|log.?in|jsession", re.I)

COMPLETENESS = {
    "full": "Full profile collected",
    "empty": "Full profile opened, but it held no details",
    "full_unverified": "Marked full, capture type unavailable",
    "partial": "Search result with contact data, full profile not collected",
    "search_only": "Full profile not collected",
    "unknown": "Historical capture type unavailable",
}
FAILURES = {   # category -> (what happened, what to do)
    "timeout": ("The database took too long to answer.", "It is tried again automatically. If it repeats, check the database load."),
    "duplicate_key": ("Another record already uses the same identifier.", "Report the reference to the development team: two profiles may be the same person."),
    "concurrent_update": ("The profile was being changed by something else at that moment.", "It is tried again automatically."),
    "missing_identifier": ("The profile has no portal identifier, so it cannot be matched to a person.", "Capture the profile again from the portal."),
    "bad_source_data": ("A stored field has an unexpected form.", "Report the reference to the development team."),
    "service_unavailable": ("The database could not be reached.", "It is tried again automatically."),
    "rejected_by_search_index": ("The search index refused this profile because of its content.", "Retry after a fix; report the reference if it repeats."),
    "search_index_unavailable": ("The search index could not be reached.", "It is tried again automatically."),
    "login_expired": ("The portal login had expired.", "An authorised person must sign in to the portal in Firefox."),
    "other": ("An unexpected problem occurred.", "Retry once; report the reference if it repeats."),
}
STAGES = {"capture": "Saving the capture", "full_profile": "Collecting the full profile", "master": "Updating the master profile",
          "index": "Updating the search index"}


PROCESSING = {"master": "Master profile is being updated now", "index": "Search index is being updated now", "verify": "Being checked in search now",
              "full_profile": "Full profile is being collected now"}
MATCHED = {
    "new": "a new master profile was created",
    "email_phone": "matched by email and phone",
    "linkedin_url": "matched by LinkedIn address",
    "portal_a_encrypted_username": "matched by portal identifier",
}


def failure(stage: str, category: str | None, *, attempts: int | None, next_retry_at: str | None, status: str | None = None) -> dict:
    what, todo = FAILURES.get(category or "other", FAILURES["other"])
    auto = bool(next_retry_at) and status != "dead"
    return {"stage": STAGES.get(stage, stage), "what": what, "automatic": auto,
            "next_step": todo if auto or "automatically" not in todo else "Automatic attempts are used up. Press Retry when the cause is fixed.",
            "attempts": attempts, "next_retry_at": next_retry_at if auto else None}


def enrichment(row: dict) -> dict[str, str]:
    """Why someone has no full profile and what can change that. One of six groups (A-F)."""
    c, err = row["completeness"], row.get("enrich_error") or ""
    if c == "full":
        if row["master_status"] != "synced" or row["index_status"] not in ("indexed",):
            return {"group": "stored", "text": "All details are stored. They only need to be passed on; the portal is not needed."}
        return {"group": "complete", "text": "Nothing to collect."}
    if c in ("full_unverified", "unknown"):
        return {"group": "unknown", "text": "It was not recorded how this profile was captured. Capturing it again settles this."}
    if not row.get("has_profile_link"):
        return {"group": "unavailable", "text": "No link to the portal profile is stored. The person must be found in a new search."}
    if LOGIN.search(err):
        return {"group": "login_expired", "text": "Waiting for authorized Firefox login: the last attempt found the portal signed out."}
    if c == "empty" or (row.get("enrich_status") == "failed" and (row.get("enrich_attempts") or 0) >= 3):
        return {"group": "unavailable", "text": "The portal did not provide the details in several attempts."}
    if row.get("enrich_status") in ("pending", "claimed"):
        return {"group": "needs_login", "text": "Queued. It continues when Firefox is open with the extension and a signed-in portal."}
    return {"group": "needs_capture", "text": "Only search result details are stored. Someone must open the profile in the portal."}


def describe(row: dict) -> dict[str, Any]:
    """The one sentence and the one next step shown for a person."""
    m, i = row["master_status"], row["index_status"]
    doc = row.get("document")    # what the index really holds; None = not asked or not reachable
    if m == "failed":
        s = ("bad", "Master profile could not be updated", "retry_sync")
    elif m == "retrying":
        s = ("wait", "Master update failed, next attempt scheduled", "retry_sync")
    elif m == "pending":
        s = ("wait", "Waiting for master synchronization", "sync")
    elif m == "missing":
        s = ("bad", "Not in master, and not queued", "sync")
    elif m == "outdated":
        s = ("wait", "Master profile contains outdated information", "sync")
    elif i == "failed":
        s = ("bad", "Search index update failed", "retry_index")
    elif i == "retrying":
        s = ("wait", "Search index update failed, next attempt scheduled", "retry_index")
    elif i == "missing" or doc == "missing" and i != "pending":
        s = ("bad", "Missing from the search index", "index")
    elif i == "pending":
        s = ("wait", "Waiting for search indexing", "index")
    elif i == "stale" or doc == "stale":
        s = ("wait", "Search shows older information", "index")
    elif m == "unchecked":
        s = ("unknown", "Searchable; not checked whether master is up to date", "sync")
    elif doc == "available":
        s = ("good", "Candidate available in search", None)
    elif doc == "undated":
        s = ("good", "Candidate available in search, age of the data unknown", None)
    else:
        s = ("unknown", "Indexed; not verified in search just now", "verify")
    if row.get("processing"):
        s = ("wait", PROCESSING[row["processing"]], None)
    tone, text, action = s
    if action is None and not row.get("processing") and row["completeness"] not in ("full",):
        action = "collect"
    out = {"tone": tone, "text": text, "action": action, "completeness_text": COMPLETENESS[row["completeness"]],
           "enrichment": enrichment(row), "searchable": True if doc in ("available", "stale", "undated") else False if doc == "missing" else None}
    if row.get("failure"):
        out["failure"] = failure(row["failure_stage"], row["failure"], attempts=row.get("attempts"), next_retry_at=row.get("next_retry_at"))
    return out


# ── Field comparison ───────────────────────────────────────────────────────
# field, label, index field, note when the index is meant to differ
FIELDS: list[tuple[str, str, str | None, str | None]] = [
    ("name", "Name", "full_name", None), ("title", "Current title", "title", None), ("company", "Current company", "current_employer", None),
    ("location", "Location", "location", None), ("skills", "Skills", "skills", None),
    ("may_also_know", "May also know", None, "Not searchable: the portal guesses these"),
    ("it_skills", "IT skills", None, "Names are part of Skills; details are not indexed"),
    ("experience", "Work history", "all_titles", "Titles and employers are indexed"),
    ("education", "Education", "schools", "Schools, degrees and subjects are indexed"),
    ("certifications", "Certifications", None, None), ("languages", "Languages", "languages", None),
    ("summary", "Summary", None, "Shortened for search"), ("industry", "Industry", "industry", None),
    ("functional_area", "Functional area", "functional_area", None), ("role", "Role", None, "Not indexed"),
    ("experience_display", "Total experience", "experience_display", None), ("current_ctc", "Current salary", "current_ctc_display", None),
    ("notice_period", "Notice period", "notice_period_display", None), ("preferred_locations", "Preferred locations", "preferred_locations", None),
    ("email", "Email", None, "Stored, never searchable"), ("phone", "Phone", None, "Stored, never searchable"),
    ("resume_updated", "Resume updated", None, "Not indexed"),
]
INDEX_FIELDS = ",".join(["id", "source_updated_at", "indexed_at", "has_full_profile", *(f[2] for f in FIELDS if f[2])])


def _names(v: Any) -> list[str]:
    if isinstance(v, str):
        try:
            v = json.loads(v)
        except ValueError:
            return [v] if v.strip() else []
    if isinstance(v, dict):
        v = [v] if v else []
    out = []
    for x in v or []:
        if isinstance(x, dict):
            x = " at ".join(str(x[k]) for k in ("designation", "title", "degree", "skill", "name", "course", "organization", "company_name",
                                                "institute", "school_name") if x.get(k))
        if x:
            out.append(str(x))
    return out


def _norm(v: Any) -> str:
    return re.sub(r"\s+", " ", str(v or "")).strip().lower()


def compare(source: dict | None, master: dict | None, doc: dict | None) -> list[dict]:
    """state: same | missing_master | missing_index | outdated_master | outdated_index | master_differs | not_indexed | empty | unverified"""
    rows = []
    for key, label, index_key, note in FIELDS:
        s, m = (source or {}).get(key), (master or {}).get(key)
        d = (doc or {}).get(index_key) if index_key else None
        structured = key in ("experience", "education", "it_skills")
        is_list = structured or key in ("skills", "may_also_know", "languages", "certifications", "preferred_locations")
        if key == "education" and not _names(s):
            s = (source or {}).get("education_summary")
        if is_list:
            s, m, d = _names(s), _names(m), _names(d)
        a, b, c = ([{_norm(x) for x in v} for v in (s, m, d)] if is_list else [_norm(v) for v in (s, m, d)])
        if not a and not b and not c:
            state = "empty"
        elif master is None:
            state = "missing_master"
        elif a and not b:
            state = "missing_master"
        elif structured:                    # stored in different forms: only presence can be judged
            state = "unverified" if a or b else "same"
        elif is_list and a - b:
            state = "outdated_master"
        elif not is_list and a and a != b and key not in ("email", "phone"):
            state = "master_differs"        # another source may have priority: not necessarily wrong
        elif index_key is None:
            state = "not_indexed"
        elif doc is None:
            state = "missing_index"
        elif (b - c) if is_list else (b != c):
            state = "outdated_index" if c else "missing_index"
        else:
            state = "same"
        rows.append({"field": key, "label": label, "source": s, "master": m, "index": d if index_key else None,
                     "indexed": index_key is not None, "state": state, "note": note})
    return rows


def timeline(trace: dict, doc: dict | None) -> list[dict]:
    """Only what was recorded. Nothing is inferred for the time before tracking."""
    p, out = trace.get("person") or {}, []

    def add(at: Any, kind: str, text: str, detail: str | None = None, ok: bool = True) -> None:
        if at:
            out.append({"at": at, "kind": kind, "text": text, "detail": detail, "ok": ok})
    add(p.get("first_captured_at"), "capture", "Candidate saved for the first time", p.get("first_method"))
    for d in trace.get("days") or []:
        f = d["flags"]
        what = ("New candidate" if f & 4 else "Upgraded from search result to full profile" if f & 12 == 8 else
                "Details changed" if f & 16 else "Seen again, nothing changed")
        how = " and ".join(t for bit, t in ((1, "search result"), (2, "full profile")) if f & bit)
        add(d["last_at"], "capture", what, f"{how}, {d['events']}x on this day" + (", the page held no details" if f & 128 else ""))
    if not trace.get("days"):
        add(p.get("last_search_at"), "capture", "Last seen in a search result")
        add(p.get("last_full_at"), "capture", "Last full profile collection")
    for link in trace.get("links") or []:
        add(link["ingested_at"], "master", "Linked to a master profile", MATCHED.get(link["match_method"], "matched with a profile we already had"))
        if link["last_synced_at"] != link["ingested_at"]:
            add(link["last_synced_at"], "master", "Last master synchronization", link.get("last_outcome"))
    add((doc or {}).get("indexed_at"), "index", "Search document written")
    e = trace.get("enrichment") or {}
    if e.get("error"):
        add(e.get("last_attempt_at"), "capture", "Full profile attempt failed",
            "portal login expired" if LOGIN.search(e["error"]) else "no usable answer from the portal", False)
    for f in trace.get("failures") or []:
        text = failure(f["stage"], f["category"], attempts=f["attempts"], next_retry_at=f["next_retry_at"], status=f["status"])
        add(f["last_failed_at"], f["stage"], f"{text['stage']} failed", f"{text['what']} Attempt {f['attempts']}.", False)
    for j in trace.get("jobs") or []:
        add(j["at"], "job", f"Job: {j['action']}" + (" (dry run)" if j["dry_run"] else ""), j["outcome"], j["outcome"] != "failed")
    return sorted(out, key=lambda x: str(x["at"]), reverse=True)
