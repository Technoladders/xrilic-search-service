"""
Candidate pipeline: wording, field comparison, limits and input checks.
Everything that needs a database was tested against a real one (see README of
the release documents); here only logic that can break without one.
"""
import asyncio

import pytest
from fastapi import HTTPException

from master_candidates.pipeline import api, config, documents, explain, jobs


def row(**k):
    return {"completeness": "full", "master_status": "synced", "index_status": "indexed", "has_profile_link": True, **k}


@pytest.mark.parametrize("k,text,action", [
    ({"master_status": "pending", "index_status": "waiting"}, "Waiting for master synchronization", "sync"),
    ({"master_status": "missing", "index_status": "waiting"}, "Not in master, and not queued", "sync"),
    ({"master_status": "outdated"}, "Master profile contains outdated information", "sync"),
    ({"master_status": "failed"}, "Master profile could not be updated", "retry_sync"),
    ({"index_status": "failed"}, "Search index update failed", "retry_index"),
    ({"index_status": "pending", "document": "missing"}, "Waiting for search indexing", "index"),
    ({"document": "missing"}, "Missing from the search index", "index"),
    ({"document": "stale"}, "Search shows older information", "index"),
    ({"document": "available"}, "Candidate available in search", None),
    ({}, "Indexed; not verified in search just now", "verify"),
])
def test_status_sentence(k, text, action):
    s = explain.describe(row(**k))
    assert (s["text"], s["action"]) == (text, action)


def test_searchable_is_claimed_only_when_the_index_said_so():
    assert explain.describe(row())["searchable"] is None
    assert explain.describe(row(document="missing"))["searchable"] is False


@pytest.mark.parametrize("k,group", [
    ({"completeness": "search_only"}, "needs_capture"),
    ({"completeness": "search_only", "enrich_status": "pending"}, "needs_login"),
    ({"completeness": "search_only", "enrich_error": "JSESSIONID expired"}, "login_expired"),
    ({"completeness": "search_only", "has_profile_link": False}, "unavailable"),
    ({"completeness": "empty"}, "unavailable"),
    ({"completeness": "unknown"}, "unknown"),
    ({"master_status": "outdated"}, "stored"),
    ({}, "complete"),
])
def test_enrichment_groups(k, group):
    assert explain.enrichment(row(**k))["group"] == group


def test_compare_marks_where_a_skill_got_stuck():
    def state(m, d):
        return {r["field"]: r for r in explain.compare(
            {"skills": ["React", "Java"]}, {"skills": m}, {"skills": d} if d is not None else None)}["skills"]["state"]
    assert state(["React"], ["React"]) == "outdated_master"
    assert state(["react", "Java"], ["React"]) == "outdated_index"
    assert state(["React", "Java"], None) == "missing_index"
    assert state(["React", "Java", "SQL"], ["Java", "React", "SQL"]) == "same"      # more in master is fine


def test_exhausted_failure_never_promises_an_automatic_retry():
    f = explain.failure("index", "timeout", attempts=5, next_retry_at="2026-01-01T00:00:00Z", status="dead")
    assert f["automatic"] is False and "automatically" not in f["next_step"]


@pytest.mark.parametrize("doc,updated,want", [
    (None, "2026-01-01T00:00:00+00:00", "missing"), ({}, "2026-01-01T00:00:00+00:00", "undated"),
    ({"source_updated_at": "2026-01-01T00:00:00+00:00"}, "2026-01-01T00:00:00Z", "available"),
    ({"source_updated_at": "2026-01-01T00:00:00+00:00"}, "2026-01-01T00:00:00.5+00:00", "stale")])
def test_document_state(doc, updated, want):
    assert documents.state(doc, updated) == want


def test_limits_are_applied_on_the_server():
    s = jobs.clean_settings({"max_rows": 10**9, "batch_size": 5000, "concurrency": 50, "rows_per_minute": -4})
    assert s == {"max_rows": config.JOB_MAX_ROWS, "batch_size": config.JOB_MAX_BATCH, "concurrency": config.JOB_MAX_CONCURRENCY,
                 "rows_per_minute": 1}


@pytest.mark.parametrize("bad", [{"evil": 1}, {"from": "yesterday"}, {"job": "1; drop"}, {"activity": "changed"}, []])
def test_bad_filters_are_refused(bad):
    with pytest.raises(HTTPException):
        api.clean_filters(bad)


def test_cache_asks_once_for_many_viewers():
    api.clear_cache()
    calls = []

    async def load():
        calls.append(1)
        await asyncio.sleep(0.01)
        return 7

    async def many():
        return await asyncio.gather(*(api.cached("k", 5, load) for _ in range(20)))
    assert asyncio.run(many()) == [7] * 20 and len(calls) == 1


def test_everything_that_changes_data_checks_the_role_uncached():
    for r in api.router.routes:
        deps = {d.call for d in r.dependant.dependencies}
        writes = r.endpoint.__name__ in ("job_create", "job_command", "retry", "switch", "history_limits", "remove_copy")
        assert (api.changer if writes else api.viewer) in deps, r.path
        if writes:          # changer itself asks for the role, uncached
            changer = next(d for d in r.dependant.dependencies if d.call is api.changer)
            assert api.require_global_superadmin in {d.call for d in changer.dependencies}, r.path


def test_a_too_broad_selection_costs_the_database_only_once(monkeypatch):
    import httpx
    api.clear_cache()
    asked = []

    async def slow(client, name, args):
        asked.append(args)
        r = httpx.Response(500, json={"code": "57014"}, request=httpx.Request("POST", "http://db/rpc"))
        raise httpx.HTTPStatusError("timeout", request=r.request, response=r)
    monkeypatch.setattr(api, "rpc", slow)

    def ask(f):
        with pytest.raises(HTTPException) as e:
            asyncio.run(api.call("pipeline_count", {"f": f}))
        assert e.value.status_code == 422
        return e.value.detail
    assert "Find people missing in master" in ask({"master": "missing"}) and "Find people" in ask({"master": "missing"})
    assert len(asked) == 1
    assert "date range" in ask({"master": "synced"}) and len(asked) == 2      # another selection is asked on its own


def test_read_only_mode_refuses_every_change_and_allows_reading(monkeypatch):
    """Every route that changes something depends on changer, so a new one without it fails here."""
    reading = {"/profiles", "/count", "/trace", "/jobs/preview", "/resume-link"}
    for r in api.router.routes:
        path, deps = r.path.removeprefix("/mc/admin/pipeline"), [d.call for d in r.dependant.dependencies]
        assert deps == ([api.viewer] if "GET" in r.methods or path in reading else [api.changer]), path
    monkeypatch.setattr(config, "READ_ONLY", True)
    with pytest.raises(HTTPException) as e:
        asyncio.run(api.changer("someone"))
    assert e.value.status_code == 409
    monkeypatch.setattr(config, "READ_ONLY", False)
    assert asyncio.run(api.changer("someone")) == "someone"


def test_rare_groups_need_a_date_and_wide_counts_stay_short():
    for f in ({"completeness": ["search_only"]}, {"completeness": ["empty", "unknown"], "source": "apollo"}):
        with pytest.raises(HTTPException):
            api.refuse_rare(f)
    for f in ({}, {"completeness": ["search_only"], "from": "2026-12-28"}, {"completeness": ["search_only", "partial"]}, {"completeness": ["empty"], "master": "pending"}):
        api.refuse_rare(f)
    assert api.quick_count({}) == api.quick_count({"completeness": ["full"]}) == api.quick_count({"login_needed": True}) == api.quick_count({"enrich_failed": True}) == (1000, 300)
    assert api.quick_count({"master": "pending"}) == (10000, 15) and api.quick_count({"from": "2026-12-28"}) == (50000, 15)


class Asking:
    """A request with this JSON body."""
    def __init__(self, body): self.body = body
    async def json(self): return self.body


def test_resume_link_is_short_lived_and_hides_the_path(monkeypatch):
    import httpx
    asked, person = [], "8b843020-4501-43fe-9c4b-e595f691447b"
    stored = {"bucket": "naukri-resumes", "path": f"{person}/ab.pdf", "file_name": 'CV "x"/y.pdf', "mime": "application/pdf"}

    async def rpc(client, name, args): return stored

    async def post(self, url, **k):
        asked.append((url, k["json"]))
        return httpx.Response(200, json={"signedURL": "/object/sign/x?token=t"}, request=httpx.Request("POST", url))
    monkeypatch.setattr(api, "rpc", rpc)
    monkeypatch.setattr(httpx.AsyncClient, "post", post)
    r = asyncio.run(api.resume_link(Asking({"id": person, "download": True}), "me"))
    assert asked[0][1] == {"expiresIn": 120} and asked[0][0].endswith(f"/object/sign/naukri-resumes/{person}/ab.pdf")
    assert r["url"].endswith("/storage/v1/object/sign/x?token=t&download=CV%20_x__y.pdf") and set(r) == {"url", "expires_in", "mime"}
    stored = None
    for body, code in (({"id": person}, 404), ({"id": "../x"}, 422)):
        with pytest.raises(HTTPException) as e:
            asyncio.run(api.resume_link(Asking(body), "me"))
        assert e.value.status_code == code


def test_without_the_resume_migration_the_page_still_works(monkeypatch):
    import httpx

    async def rpc(client, name, args):
        r = httpx.Response(404, json={"code": "PGRST202"}, request=httpx.Request("POST", "http://db/rpc"))
        raise httpx.HTTPStatusError("missing", request=r.request, response=r)
    monkeypatch.setattr(api, "rpc", rpc)
    api.clear_cache()
    assert asyncio.run(api.resumes(None, "me")) == {"installed": False}
    # A filter the database would ignore must never mean "everybody".
    for ask in (api.profiles(Asking({"filters": {"resume": "failed"}}), "me"), api.count(Asking({"filters": {"resume": "failed"}}), "me"),
                api.job_preview(Asking({"action": "sync", "filters": {"resume": "failed"}}), "me")):
        with pytest.raises(HTTPException) as e:
            asyncio.run(ask)
        assert e.value.status_code == 503 and "Resume filters" in e.value.detail


def test_resume_filters_are_checked():
    ok = {"resume": "missing", "completeness": ["full"]}
    assert api.clean_filters(ok) == ok
    for bad in ({"resume_event": "saved"}, {"resume_event": "saved", "resume_from": "yesterday"}):
        with pytest.raises(HTTPException):
            api.clean_filters(bad)
    assert api.quick_count({"resume_event": "saved", "resume_from": "2026-12-30"}) == (50000, 15) and api.quick_count({"resume": "pdf"}) == (1000, 300)
