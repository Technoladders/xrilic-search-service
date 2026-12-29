"""
sync_service/master_candidates/test_backfill_safety.py

The backfill: no lost updates, no pointless writes, bounded runs.
FakeDb applies PostgREST filters to in-memory tables, so the real match.py /
worker.py / state.py code runs unmodified against it.
"""
import asyncio
import copy
import json
from collections import Counter
from datetime import datetime, timedelta, timezone

import httpx
import pytest

from master_candidates.backfill import config, match, state, worker
from master_candidates.backfill.throttle import Throttle, rate_limit_delay

RealClient = httpx.AsyncClient
KEYS = {"candidate_identities": ("identity_type", "identity_value"), "master_candidates": ("id",),
        "candidate_source_links": ("source", "source_row_id")}


class FakeDb:
    def __init__(self, naukri=(), **control):
        self.t = {"naukri_candidates": list(naukri), "master_candidates": [], "candidate_source_links": [],
                  "candidate_identities": [], "candidate_merge_queue": [], "master_candidates_backfill_errors": [],
                  "master_candidates_backfill_progress": [],
                  "master_candidates_backfill_control": [{
                      "process_name": "portal_a", "desired_state": "running", "batch_size": 10, "concurrency": 1,
                      "cursor_updated_at": None, "cursor_id": None, "last_batch_number": 0,
                      "worker_heartbeat_at": None, "max_rows": None, "rows_per_minute": None, "session_rows": 0,
                      **control}]}
        self.calls: list[tuple[str, str]] = []
        self.fail: dict[tuple[str, str], int] = {}     # (method, table) -> times to fail
        self.pressure = {"connections": 20, "max_connections": 90, "waiting_on_disk": 0, "waiting_on_locks": 0}
        self.clock = 0

    @property
    def control(self):
        return self.t["master_candidates_backfill_control"][0]

    def _match(self, row, params):
        for k, v in params.multi_items():
            if k in ("select", "order", "limit", "on_conflict", "or"):
                continue
            op, _, want = v.partition(".")
            have = row.get(k)
            if op == "eq" and str(have) != want or op == "in" and str(have) not in want[1:-1].split(",") \
                    or op == "is" and have is not None or op == "gte" and have < want or op == "gt" and have <= want:
                return False
        return True

    def handler(self, req):
        table = req.url.path.rsplit("/", 1)[-1]
        self.calls.append((req.method, table))
        if table == "pipeline_db_pressure":
            return httpx.Response(200, json=self.pressure)
        if table.startswith("pipeline_"):
            return httpx.Response(204)
        if self.fail.get((req.method, table)):
            self.fail[(req.method, table)] -= 1
            return httpx.Response(500, json={"code": "57014"})
        rows, p = self.t[table], req.url.params
        if req.method == "GET":
            found = [r for r in rows if self._match(r, p)]
            if table == "naukri_candidates" and "limit" in p:
                key = (self.control["cursor_updated_at"], self.control["cursor_id"])
                found = sorted((r for r in found if key[0] is None or (r["updated_at"], r["id"]) > key),
                               key=lambda r: (r["updated_at"], r["id"]))[:int(p["limit"])]
            cols = p.get("select", "*").split(",")
            return httpx.Response(200, json=[
                copy.deepcopy({k: v for k, v in r.items() if cols == ["*"] or k in cols}) for r in found])
        body = json.loads(req.content)
        self.clock += 1
        stamp = f"2026-12-24T00:00:{self.clock % 60:02d}.{self.clock:06d}+00:00"
        if req.method == "PATCH":
            hit = [r for r in rows if self._match(r, p)]
            for r in hit:
                r.update(body)
                if table == "master_candidates":
                    r["updated_at"] = stamp
            return httpx.Response(200, json=[{"id": r.get("id")} for r in hit])
        done = []
        for item in body if isinstance(body, list) else [body]:
            key = KEYS.get(table)
            if key and any(all(r.get(k) == item.get(k) for k in key) for r in rows):
                continue
            item = {"id": f"{table}-{len(rows)}", **item}
            if table == "master_candidates":
                item["updated_at"] = stamp
            rows.append(item)
            done.append(item)
        return httpx.Response(201, json=done)

    def client(self):
        return RealClient(transport=httpx.MockTransport(self.handler))

    async def ingest(self, row):
        self.calls.clear()
        async with self.client() as c:
            return await match.ingest_backfill_row(c, row)

    def writes(self, table="master_candidates"):
        return sum(1 for m, t in self.calls if t == table and m != "GET")


def person(i=1, **extra):
    return {"id": f"0000000{i}-0000-4000-8000-000000000000", "encrypted_username": f"enc{i}", "name": f"Person {i}",
            "updated_at": f"2026-12-20T00:00:0{i}+00:00", "key_skills_array": ["React"], "curr_designation": "Developer",
            "email": f"p{i}@example.com", "current_ctc_lacs": 12.5, "capture_count": 1, **extra}


@pytest.fixture(autouse=True)
def settings(monkeypatch):
    monkeypatch.setattr(config, "SKIP_UNCHANGED", "on")
    monkeypatch.setattr(worker, "_stop_event", asyncio.Event())

    real_sleep = asyncio.sleep
    waits = []

    async def no_wait(sec):
        waits.append(sec)
        await real_sleep(0)
    monkeypatch.setattr(worker, "_wait", no_wait)
    monkeypatch.setattr(worker.asyncio, "sleep", no_wait)
    return waits


# ── lost updates ───────────────────────────────────────────────────────────
@pytest.mark.parametrize("mode", ["off", "shadow", "on"])
async def test_a_retry_after_a_failed_link_write_keeps_newer_data(monkeypatch, mode):
    """The defect: the retry reported success but kept ["React"]."""
    monkeypatch.setattr(config, "SKIP_UNCHANGED", mode)
    db = FakeDb()
    db.fail[("POST", "candidate_source_links")] = 1
    first = await db.ingest(person())
    second = await db.ingest(person(key_skills_array=["React", "Java"], updated_at="2026-12-21T00:00:00+00:00"))
    assert not first.ok and second.ok
    assert len(db.t["master_candidates"]) == 1
    assert db.t["master_candidates"][0]["skills"] == ["React", "Java"]
    assert len(db.t["candidate_source_links"]) == 1


async def test_a_retry_with_the_same_data_changes_nothing():
    db = FakeDb()
    for _ in range(3):
        assert (await db.ingest(person())).ok
    assert [len(db.t[t]) for t in ("master_candidates", "candidate_source_links")] == [1, 1]


async def test_identities_missing_from_a_half_finished_attempt_are_still_written():
    """Skipping the unchanged master must not skip the rest of the retry."""
    db = FakeDb()
    db.fail[("POST", "candidate_identities")] = 1
    assert not (await db.ingest(person())).ok
    assert db.t["candidate_identities"] == []
    r = await db.ingest(person())
    assert r.ok and r.outcome == "unchanged"
    assert {i["identity_type"] for i in db.t["candidate_identities"]} >= {"portal_a_encrypted_username", "email_normalized"}


# ── unchanged data ─────────────────────────────────────────────────────────
async def test_an_unchanged_person_costs_no_master_write():
    db = FakeDb()
    await db.ingest(person())
    synced = db.t["candidate_source_links"][0]["last_synced_at"] = "2026-12-01T00:00:00+00:00"
    r = await db.ingest(person(capture_count=2, updated_at="2026-12-20T05:00:00+00:00"))
    assert r.outcome == "unchanged" and db.writes() == 0
    assert db.t["candidate_source_links"][0]["last_synced_at"] > synced   # still counted as checked


async def test_freshness_is_kept_with_a_small_write():
    db = FakeDb()
    await db.ingest(person())
    r = await db.ingest(person(updated_at="2026-12-23T00:00:00+00:00"))
    assert r.outcome == "freshness" and db.writes() == 1
    assert db.t["master_candidates"][0]["data_freshness"].startswith("2026-12-23")
    r = await db.ingest(person(updated_at="2026-12-23T01:00:00+00:00", naukri_active_date="2026-12-23"))
    assert r.outcome == "freshness"
    assert db.t["master_candidates"][0]["last_active_date"] == "2026-12-23"


@pytest.mark.parametrize("change,field,want", [
    ({"key_skills_array": ["React", "Go"]}, "skills", ["React", "Go"]),
    ({"curr_designation": "Lead"}, "title", "Lead"),
    ({"has_full_profile": True}, "has_full_profile", True),
    ({"current_ctc_lacs": 15}, "current_ctc_lacs", 15.0),
    ({"phone": "9876543210"}, "contact_availability", {"phone": True, "work_email": False, "personal_email": True}),
    ({"projects": [{"title": "x"}]}, "projects", [{"title": "x"}]),
])
async def test_every_real_change_reaches_master(change, field, want):
    db = FakeDb()
    await db.ingest(person(has_full_profile=change.get("has_full_profile") is None))
    r = await db.ingest(person(**{"has_full_profile": True, **change}))
    assert r.outcome == "updated" and db.t["master_candidates"][0][field] == want


async def test_changed_mode_sends_only_what_changed_and_keeps_the_rest():
    db = FakeDb()
    await db.ingest(person(has_full_profile=True, historical_employment=[{"designation": "Dev", "organization": "Acme"}]))
    before = copy.deepcopy(db.t["master_candidates"][0])
    before["resume_text"] = db.t["master_candidates"][0]["resume_text"] = "kept"
    await db.ingest(person(has_full_profile=True, curr_designation="Lead",
                           historical_employment=[{"designation": "Dev", "organization": "Acme"}]))
    after = db.t["master_candidates"][0]
    changed = {k for k in after if after[k] != before.get(k)}
    assert changed <= {"title", "updated_at", "last_seen_at", "data_freshness", "raw_profile_by_source"}
    assert after["experience"] == before["experience"] and after["resume_text"] == "kept"


@pytest.mark.parametrize("mode", ["off", "shadow", "on"])
async def test_a_stored_resume_text_is_neither_read_nor_lost(monkeypatch, mode):
    monkeypatch.setattr(config, "SKIP_UNCHANGED", mode)
    db = FakeDb()
    await db.ingest(person(has_full_profile=True))
    db.t["master_candidates"][0]["resume_text"] = "long text"
    await db.ingest(person(has_full_profile=True, curr_designation="Lead"))
    m = db.t["master_candidates"][0]
    assert (m["resume_text"], m["title"]) == ("long text", "Lead")
    assert "resume_text" not in match._MERGE_SELECT


@pytest.mark.parametrize("mode,outcome", [("shadow", "unchanged"), ("off", "updated")])
async def test_shadow_and_off_still_write_everything(monkeypatch, mode, outcome):
    monkeypatch.setattr(config, "SKIP_UNCHANGED", mode)
    db = FakeDb()
    await db.ingest(person())
    r = await db.ingest(person(updated_at="2026-12-20T05:00:00+00:00"))
    assert r.outcome == outcome and db.writes() == 1


@pytest.mark.parametrize("old,new,same", [
    (None, "", True), ([], None, True), ("12.50", 12.5, True), (12, 12.0, True), ("a", "A", False),
    (True, 1.0, True), (False, None, False), ([1], [1, 2], False), ("2026-01-01", "2026-01-02", False)])
def test_same(old, new, same):
    assert match._same(old, new) is same


async def test_requests_per_candidate():
    """The numbers in the release review come from here."""
    db = FakeDb()
    await db.ingest(person(has_full_profile=True))
    new = Counter(m for m, _ in db.calls)
    await db.ingest(person(has_full_profile=True))
    unchanged = Counter(m for m, _ in db.calls)
    await db.ingest(person(has_full_profile=True, curr_designation="Lead"))
    changed = Counter(m for m, _ in db.calls)
    assert (sum(new.values()), sum(unchanged.values()), sum(changed.values())) == (5, 4, 5)
    assert unchanged["GET"] == 2 and changed["GET"] == 2


# ── bounded runs ───────────────────────────────────────────────────────────
async def run_worker(monkeypatch, db):
    monkeypatch.setattr(worker.httpx, "AsyncClient", lambda *a, **k: db.client())
    await asyncio.wait_for(worker.run_backfill_loop(), 10)


async def test_a_run_stops_at_its_row_limit_and_continues_later(monkeypatch):
    db = FakeDb([person(i) for i in range(1, 10)], batch_size=4, max_rows=6)
    await run_worker(monkeypatch, db)
    assert len(db.t["candidate_source_links"]) == 6
    assert db.control["desired_state"] == "paused" and "row limit reached: 6" in db.control["last_error"]
    db.control.update(desired_state="running", session_rows=0)
    await run_worker(monkeypatch, db)
    assert len(db.t["candidate_source_links"]) == 9
    assert db.control["last_run_status"] == "completed"


async def test_a_restart_does_not_grant_a_new_allowance(monkeypatch):
    db = FakeDb([person(i) for i in range(1, 10)], batch_size=4, max_rows=6, session_rows=4)
    await run_worker(monkeypatch, db)
    assert len(db.t["candidate_source_links"]) == 2


async def test_limits_also_hold_before_the_migration(monkeypatch):
    monkeypatch.setattr(state, "DEFAULT_MAX_ROWS", 3)
    db = FakeDb([person(i) for i in range(1, 10)])
    for k in ("max_rows", "rows_per_minute", "session_rows"):
        del db.control[k]
    await run_worker(monkeypatch, db)
    assert len(db.t["candidate_source_links"]) == 3 and "session_rows" not in db.control


def test_a_stored_concurrency_of_20_is_capped():
    ctrl = state._row_to_control({"process_name": "portal_a", "desired_state": "running", "concurrency": 20, "batch_size": 2000})
    assert (ctrl.concurrency, ctrl.batch_size) == (5, 500)


async def test_a_page_is_saved_with_few_writes(monkeypatch):
    db = FakeDb([person(i, id=f"{i:08d}-0000-4000-8000-000000000000", encrypted_username=f"e{i}",
                        updated_at=f"2026-12-20T00:00:{i:02d}+00:00") for i in range(1, 60)], batch_size=100)
    await run_worker(monkeypatch, db)
    assert len(db.t["candidate_source_links"]) == 59
    assert db.writes("master_candidates_backfill_control") <= 5   # 3 checkpoints, completed


async def test_a_worker_killed_mid_page_loses_and_doubles_nothing(monkeypatch):
    db = FakeDb([person(i) for i in range(1, 7)], batch_size=6)
    real, count = match.ingest_backfill_row, []

    async def dies(client, row, **k):
        count.append(row["id"])
        if len(count) == 4:
            raise asyncio.CancelledError()
        return await real(client, row, **k)
    monkeypatch.setattr(worker.match, "ingest_backfill_row", dies)
    with pytest.raises(asyncio.CancelledError):
        await run_worker(monkeypatch, db)
    assert len(db.t["candidate_source_links"]) == 3 and db.control["cursor_id"] is None   # not saved yet
    monkeypatch.setattr(worker.match, "ingest_backfill_row", real)
    await run_worker(monkeypatch, db)
    assert len(db.t["master_candidates"]) == len(db.t["candidate_source_links"]) == 6


async def test_rows_captured_during_a_run_are_included_with_their_newest_data(monkeypatch):
    db = FakeDb([person(i) for i in range(1, 5)], batch_size=2)
    real, seen = match.ingest_backfill_row, []

    async def capture_meanwhile(client, row, **k):
        if not seen:
            db.t["naukri_candidates"][3].update(curr_designation="Lead", updated_at="2026-12-22T00:00:00+00:00")
            db.t["naukri_candidates"].append(person(5, updated_at="2026-12-22T00:00:01+00:00"))
        seen.append(row["id"])
        return await real(client, row, **k)
    monkeypatch.setattr(worker.match, "ingest_backfill_row", capture_meanwhile)
    await run_worker(monkeypatch, db)
    titles = {m["full_name"]: m["title"] for m in db.t["master_candidates"]}
    assert len(titles) == 5 and titles["Person 4"] == "Lead"


FULL = {"has_full_profile": True}     # only a full profile replaces what master holds


def captured_and_synced_meanwhile(db, real):
    """Person 2 is captured again and synced by another worker after this one has read its page."""
    done = []

    async def ingest(client, row, **k):
        if not done:
            done.append(1)
            new = db.t["naukri_candidates"][1]
            new.update(curr_designation="Lead", updated_at="2026-12-22T00:00:00+00:00")
            await real(client, dict(new))
        return await real(client, row, **k)
    return ingest


async def test_a_job_never_leaves_older_data_over_a_newer_capture(monkeypatch):
    from master_candidates.pipeline import sync
    db = FakeDb([person(1, **FULL), person(2, **FULL)])
    monkeypatch.setattr(match, "ingest_backfill_row", captured_and_synced_meanwhile(db, match.ingest_backfill_row))
    async with db.client() as c:
        out = await sync.sync_rows(c, [{"id": person(i)["id"]} for i in (1, 2)], mode="backfill")
    assert [r["outcome"] for r in out][0] == "created" and all(r["outcome"] != "failed" for r in out)
    assert {m["full_name"]: m["title"] for m in db.t["master_candidates"]} == {"Person 1": "Developer", "Person 2": "Lead"}


async def test_a_limited_backfill_never_leaves_older_data_over_a_newer_capture(monkeypatch):
    db = FakeDb([person(i, **FULL) for i in range(1, 4)], batch_size=2, max_rows=2)     # it stops before it meets person 2 again
    monkeypatch.setattr(match, "ingest_backfill_row", captured_and_synced_meanwhile(db, match.ingest_backfill_row))
    await run_worker(monkeypatch, db)
    assert {m["full_name"]: m["title"] for m in db.t["master_candidates"]} == {"Person 1": "Developer", "Person 2": "Lead"}


T0, T1, T2 = (f"2026-{m}-01T10:00:00+00:00" for m in ("03", "07", "11"))


@pytest.fixture
def newer_wins(monkeypatch):
    monkeypatch.setattr(config, "SEARCH_UPDATES_MASTER", True)


def seen(i, when, **kw):
    """A person as the portal showed them at `when`."""
    return person(i, **{"captured_at": T0, "search_batch_at": when, "updated_at": when, **kw})


@pytest.mark.parametrize("switch, title", [(False, "Developer"), (True, "Lead")])
async def test_a_newer_search_result_replaces_the_job_only_when_switched_on(monkeypatch, switch, title):
    monkeypatch.setattr(config, "SEARCH_UPDATES_MASTER", switch)
    db = FakeDb([])
    await db.ingest(seen(1, T1, curr_organization="Old Co"))
    before = dict(db.t["master_candidates"][0])
    await db.ingest(seen(1, T2, curr_designation="Lead", curr_organization="New Co"))
    await db.ingest(seen(1, T2, curr_designation=None, curr_organization="", email=None, key_skills_array=[]))   # empty never erases
    m = db.t["master_candidates"][0]
    assert m["title"] == title and m["company_name"] == ("New Co" if switch else "Old Co")
    assert m["skills"] == before["skills"] and m["available_emails"] == before["available_emails"]
    if switch:      # the earlier job is kept, no longer as the current one
        assert [(e["title"], e["company_name"], e["is_current"]) for e in m["experience"]] == [("Lead", "New Co", True), ("Developer", "Old Co", False)]


async def test_a_better_source_keeps_its_job(newer_wins):
    db = FakeDb([])
    await db.ingest(seen(1, T1))
    db.t["master_candidates"][0]["primary_source"] = "contactout"
    await db.ingest(seen(1, T2, curr_designation="Lead"))
    await db.ingest(seen(1, T2, curr_designation="Lead", **FULL))
    assert db.t["master_candidates"][0]["title"] == "Developer"


async def test_a_newer_search_result_does_not_downgrade_a_full_profile(newer_wins):
    db = FakeDb([])
    await db.ingest(seen(1, T1, localdb_profile_at=T1, **FULL))
    before = dict(db.t["master_candidates"][0])
    await db.ingest(seen(1, T2, curr_designation="Lead", historical_employment=None, phone=None))
    m = db.t["master_candidates"][0]
    assert m["title"] == "Lead" and m["has_full_profile"] is True
    for f in ("experience", "education", "skills", "available_phones", "available_emails", "structured_skills"):
        assert m[f] == before[f], f


async def test_an_older_capture_never_replaces_a_newer_job(newer_wins):
    db = FakeDb([])
    await db.ingest(seen(1, T2, curr_designation="Lead"))
    m = db.t["master_candidates"][0]
    # the same person from an older record: updated_at is recent because a resume was attached later
    await db.ingest(seen(1, T1, updated_at="2026-12-20T00:00:00+00:00"))
    assert m["title"] == "Lead"
    # an older FULL profile brings its history, not its old job
    await db.ingest(seen(1, T1, localdb_profile_at=T1, **FULL))
    assert m["title"] == "Lead" and m["has_full_profile"] is True and m["experience"]
    # and it did not make the stored date older: the same record again changes nothing
    await db.ingest(seen(1, T1, localdb_profile_at=T1, **FULL))
    assert m["title"] == "Lead" and m["raw_profile_by_source"]["_employment"]["as_of"].startswith("2026-11-01")
    # a newer full profile wins completely
    await db.ingest(seen(1, T2, localdb_profile_at="2026-12-01T00:00:00+00:00", curr_designation="Head", **FULL))
    assert m["title"] == "Head"


async def test_older_never_wins_with_the_switch_off_either():
    db = FakeDb([])
    await db.ingest(seen(1, T2, localdb_profile_at=T2, curr_designation="Lead", **FULL))
    await db.ingest(seen(1, T1, localdb_profile_at=T1, **FULL))
    assert db.t["master_candidates"][0]["title"] == "Lead"


@pytest.mark.parametrize("fresh, title", [(T0, "Lead"), (T2, "Developer")])
async def test_another_source_without_capture_dates_is_compared_by_its_own_date(newer_wins, fresh, title):
    db = FakeDb([])
    await db.ingest(seen(1, T0))
    db.t["master_candidates"][0].update(primary_source="talent_pool", data_freshness=fresh, raw_profile_by_source={"talent_pool": {}})
    await db.ingest(seen(1, T1, curr_designation="Lead"))
    assert db.t["master_candidates"][0]["title"] == title


async def test_a_newer_job_counts_as_a_change_when_unchanged_people_are_skipped(monkeypatch, newer_wins):
    monkeypatch.setattr(config, "SKIP_UNCHANGED", "on")
    db = FakeDb([])
    await db.ingest(seen(1, T1))
    assert (await db.ingest(seen(1, T2, curr_designation="Lead"))).outcome == "updated"
    assert db.t["master_candidates"][0]["title"] == "Lead"
    assert (await db.ingest(seen(1, T2, curr_designation="Lead"))).outcome in ("unchanged", "freshness")


async def test_a_person_changing_all_the_time_is_left_to_the_retry(monkeypatch):
    from master_candidates.pipeline import sync
    db, real, n = FakeDb([person(1)]), match.ingest_backfill_row, []

    async def ingest(client, row, **k):
        n.append(1)
        db.t["naukri_candidates"][0]["updated_at"] = f"2026-12-22T00:00:{len(n):02d}+00:00"
        return await real(client, row, **k)
    monkeypatch.setattr(match, "ingest_backfill_row", ingest)
    async with db.client() as c:
        out = await sync.sync_rows(c, [{"id": person(1)["id"]}], mode="live")
    assert out[0]["outcome"] == "failed" and out[0]["error"] == "source_changed_repeatedly" and len(n) == 4
    assert ("POST", "pipeline_record_failures") in db.calls


async def test_a_failed_check_keeps_the_batch(monkeypatch):
    from master_candidates.pipeline import sync
    db = FakeDb([person(1)])
    real = match.ingest_backfill_row

    async def ingest(client, row, **k):
        db.fail[("GET", "naukri_candidates")] = 1
        return await real(client, row, **k)
    monkeypatch.setattr(match, "ingest_backfill_row", ingest)
    async with db.client() as c:
        with pytest.raises(httpx.HTTPError):
            await sync.sync_rows(c, [{"id": person(1)["id"]}], mode="live")
    assert ("POST", "pipeline_sync_done") not in db.calls


async def test_many_failures_pause_the_run_and_are_recorded_safely(monkeypatch):
    db = FakeDb([person(i) for i in range(1, 9)], batch_size=8)
    db.fail[("GET", "candidate_source_links")] = 6
    await run_worker(monkeypatch, db)
    assert db.control["desired_state"] == "paused" and "6 of 8 rows failed" in db.control["last_error"]
    assert len([c for c in db.calls if c[1] == "pipeline_record_failures"]) == 6
    errors = [e["error_message"] for e in db.t["master_candidates_backfill_errors"]]
    assert errors == ["http_500 GET candidate_source_links (57014)"] * 6


async def test_an_outage_backs_off_and_finally_pauses(monkeypatch, settings):
    db = FakeDb([person(1)])
    db.fail[("GET", "naukri_candidates")] = 99
    await run_worker(monkeypatch, db)
    assert settings[:6] == [15, 30, 60, 120, 240, 300]
    assert db.control["desired_state"] == "paused" and "10 errors in a row" in db.control["last_error"]
    assert db.control["cursor_id"] is None


async def test_database_pressure_waits_then_pauses(monkeypatch, settings):
    db = FakeDb([person(1)])
    db.pressure["waiting_on_disk"] = 5
    await run_worker(monkeypatch, db)
    assert db.t["candidate_source_links"] == [] and settings == [5.0, 10.0]
    assert "waiting for disk" in db.control["last_error"]


async def test_switched_off_means_nothing_starts(monkeypatch):
    monkeypatch.setattr(config, "ENABLED", False)
    db = FakeDb([person(1)])
    async with db.client() as c:
        assert await worker.start(c) == {"ok": False, "disabled": True}
    await worker.claim_watchdog()   # returns instead of looping
    assert db.calls == []


async def test_a_requested_limit_is_refused_when_it_cannot_be_kept():
    db = FakeDb([person(1)], desired_state="stopped")
    del db.control["session_rows"]
    async with db.client() as c:
        assert (await worker.start(c, max_rows=10))["limits_unavailable"]
    assert db.control["desired_state"] == "stopped"


def test_throttle_slows_down_then_pauses_and_recovers():
    t = Throttle()
    page = dict(rows=100, errors=0, settings=(100, 1))
    for _ in range(3):
        assert t.after_page(seconds=100, **page) is None
    assert t.after_page(seconds=250, **page) is None and t.extra_delay == 2.0
    assert t.after_page(seconds=250, **page) is None and t.extra_delay == 4.0
    assert t.after_page(seconds=100, **page) is None and t.extra_delay == 2.0
    assert "longer" in t.after_page(seconds=600, **page)
    assert t.after_page(seconds=600, rows=100, errors=0, settings=(100, 2)) is None   # new baseline


def test_rate_limit():
    assert rate_limit_delay(25, 5, 100) == 10.0
    assert rate_limit_delay(25, 60, 100) == 0.0 and rate_limit_delay(25, 1, 0) == 0.0
