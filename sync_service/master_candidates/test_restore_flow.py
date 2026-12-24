"""
sync_service/master_candidates/test_restore_flow.py

Skills added by a later capture reach master, a half-finished insert can't
create a second master, failed updates are retried, and admin routes verify
the caller.
"""
import json

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from master_candidates import admin_api, ingest
from master_candidates.backfill import mapping, match, state
from master_candidates.backfill.api import require_global_superadmin
from master_candidates.backfill.worker import SELECT_FIELDS


# ── skills ─────────────────────────────────────────────────────────────────
UPGRADED = {
    "id": "n1", "encrypted_username": "enc", "has_full_profile": True,
    "key_skills_array": ["React"],                          # set once, on insert
    "key_skills_from_html": ["react", "Java", " "],         # refreshed by the full capture
    "it_skills": [{"skill": "Node.js"}, {"skill": None}, "junk"],
    "may_also_know_skills": ["Angular"],
}


@pytest.mark.parametrize("map_skills", [
    lambda r: mapping.map_row(r)["skills"],
    lambda r: ingest.map_row(r)["p_payload"]["skills"],
])
def test_skills_from_a_later_full_capture_are_mapped(map_skills):
    assert map_skills(UPGRADED) == ["React", "Java", "Node.js"]


def test_worker_selects_every_skill_column():
    assert {"key_skills_array", "key_skills_from_html", "it_skills"} <= set(SELECT_FIELDS.split(","))


@pytest.mark.parametrize("row", [{}, {"key_skills_array": None, "key_skills_from_html": None, "it_skills": None}])
def test_no_skills_is_an_empty_list(row):
    assert mapping.source_skills(row) == []


# ── retry after a half-finished insert ─────────────────────────────────────
async def test_retry_after_a_failed_link_write_reuses_the_same_master():
    masters, links, link_failures = {}, [], [500]

    def handler(req: httpx.Request) -> httpx.Response:
        path = req.url.path
        if req.method == "GET":
            found = list(masters.values()) if path.endswith("/master_candidates") and "id" in req.url.params else []
            return httpx.Response(200, json=found)
        body = json.loads(req.content)
        if req.method == "PATCH":
            masters[req.url.params["id"][3:]].update(body)
            return httpx.Response(200, json=[{"id": req.url.params["id"][3:]}])
        if path.endswith("/master_candidates"):
            assert "ignore-duplicates" in req.headers["Prefer"]
            assert req.url.params["on_conflict"] == "id"
            existed = body["id"] in masters
            masters.setdefault(body["id"], body)
            return httpx.Response(201, json=[] if existed else [{"id": body["id"]}])
        if path.endswith("/candidate_source_links"):
            if link_failures:
                return httpx.Response(link_failures.pop())
            links.append(body["master_candidate_id"])
            return httpx.Response(201, json=[body])
        return httpx.Response(201, json=[])

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
        first = await match.ingest_backfill_row(c, UPGRADED)
        second = await match.ingest_backfill_row(c, UPGRADED)
    assert not first.ok and second.ok
    assert len(masters) == 1
    assert links == [second.master_candidate_id] == list(masters)


# ── retry worklist ─────────────────────────────────────────────────────────
async def test_failed_updates_of_linked_candidates_are_retried():
    errors = [  # newest first, as the query orders them
        {"source_row_id": "unlinked", "occurred_at": "2026-12-05T00:00:00+00:00"},
        {"source_row_id": "failed_update", "occurred_at": "2026-12-04T00:00:00+00:00"},
        {"source_row_id": "fixed_later", "occurred_at": "2026-12-03T00:00:00+00:00"},
        {"source_row_id": "failed_update", "occurred_at": "2026-11-01T00:00:00+00:00"},
    ]
    links = [
        {"source_row_id": "failed_update", "last_synced_at": "2026-11-20T00:00:00+00:00"},
        {"source_row_id": "fixed_later", "last_synced_at": "2026-12-10T00:00:00+00:00"},
    ]

    def handler(req):
        return httpx.Response(200, json=links if req.url.path.endswith("source_links") else errors)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
        assert await state.get_unretried_error_source_ids(c, 10) == ["unlinked", "failed_update"]


# ── admin routes ───────────────────────────────────────────────────────────
ADMIN_ROUTES = [r for r in admin_api.router.routes if "/admin/" in r.path]


def test_every_admin_route_verifies_a_superadmin():
    assert len(ADMIN_ROUTES) >= 6
    for r in ADMIN_ROUTES:
        used = {d.call for dep in r.dependant.dependencies for d in [dep, *dep.dependencies]}
        assert require_global_superadmin in used, r.path


def test_a_made_up_token_is_refused_before_anything_runs(monkeypatch):
    async def must_not_run(*_a, **_k):
        raise AssertionError("ran without authorization")
    monkeypatch.setattr(admin_api, "index_ids", must_not_run)

    real = httpx.AsyncClient
    monkeypatch.setattr("master_candidates.backfill.api.httpx.AsyncClient",
                        lambda *a, **k: real(transport=httpx.MockTransport(lambda _r: httpx.Response(401))))
    app = FastAPI()
    app.include_router(admin_api.router)
    http = TestClient(app)
    for headers in ({}, {"Authorization": "Bearer nonsense"}):
        r = http.post("/mc/admin/index/reindex-ids", json={"ids": ["x"]}, headers=headers)
        assert r.status_code == 401
