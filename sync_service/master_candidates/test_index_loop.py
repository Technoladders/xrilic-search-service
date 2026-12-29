"""
sync_service/master_candidates/test_index_loop.py

The master_candidates -> Typesense loop: it must survive any failed call,
never skip rows, and never let candidate data into logs or run rows.
"""
import asyncio
import json
import logging

import httpx
import pytest

from master_candidates import indexer, typesense_client


class FakeBackend:
    """Supabase + Typesense in one transport. `rows` is master_candidates;
    the cursor filters are applied the way PostgREST would."""

    def __init__(self, rows=(), batch_size=2, state="running", reject=()):
        self.rows = sorted(rows, key=lambda r: (r["updated_at"], r["id"]))
        self.control = {"process_name": "index", "desired_state": state, "cursor_updated_at": None,
                        "cursor_naukri_id": None, "poll_interval_sec": 60, "batch_size": batch_size,
                        "concurrency": 1}
        self.reject = set(reject)
        self.indexed: list[str] = []
        self.finished: list[dict] = []
        self.fail_control_reads = 0
        self.pause_after_first_batch = False
        self.failures: dict[str, dict] = {}      # pipeline_failures, stage index
        self.failure_store_down = False
        self.catchup = "paused"
        self.outage: dict | None = None          # answer for every document while set
        self.imports = 0
        self.deleted: list[str] = []

    def handler(self, req: httpx.Request) -> httpx.Response:
        path, params = req.url.path, req.url.params
        if path.endswith("/mc_process_control"):
            if params.get("process_name") == "eq.index_catchup":
                return httpx.Response(200, json=[{**self.control, "process_name": "index_catchup",
                                                  "desired_state": self.catchup}])
            if req.method == "GET":
                if self.fail_control_reads:
                    self.fail_control_reads -= 1
                    return httpx.Response(503)
                return httpx.Response(200, json=[self.control])
            self.control.update(json.loads(req.content))
            return httpx.Response(204)
        if path.endswith("/mc_process_runs"):
            if req.method == "PATCH":
                self.finished.append(json.loads(req.content))
            return httpx.Response(201)
        if "pipeline_failures" in path or "/rpc/pipeline_" in path:
            if self.failure_store_down:
                return httpx.Response(404, json={"code": "PGRST202"})
            if req.method == "GET":
                return httpx.Response(200, json=[{"ref_id": k} for k in self.failures])
            body = json.loads(req.content)
            if path.endswith("pipeline_record_failures"):
                self.failures.update({r["ref_id"]: r for r in body["p_rows"]})
            else:
                for i in body["p_ids"]:
                    self.failures.pop(i, None)
            return httpx.Response(200, json=1)
        if req.method == "DELETE":
            self.deleted.append(path.rsplit("/", 1)[-1])
            return httpx.Response(200, json={})
        if path.endswith("/master_candidates") and "id" in params:
            wanted = params["id"][4:-1].split(",")
            return httpx.Response(200, json=[r for r in self.rows if r["id"] in wanted])
        if path.endswith("/master_candidates"):
            assert params["order"] == "updated_at.asc,id.asc"
            settled = next(v[4:] for v in params.get_list("updated_at") if v.startswith("lte."))
            key = (self.control["cursor_updated_at"], self.control["cursor_naukri_id"])
            page = [r for r in self.rows if r["updated_at"] <= settled
                    and (key[0] is None or (r["updated_at"], r["id"]) > (key[0], key[1] or "~"))]
            if key[0] and key[1]:
                assert f"id.gt.{key[1]}" in params["or"]
            return httpx.Response(200, json=page[:int(params["limit"])])
        if path.endswith("/documents/import"):
            out = []
            self.imports += 1
            if isinstance(self.outage, int):
                return httpx.Response(self.outage)
            for line in req.content.decode().split("\n"):
                doc = json.loads(line)
                if self.outage:
                    out.append(self.outage)
                elif doc["id"] in self.reject:
                    out.append({"success": False, "code": 400, "error": "bad field", "document": line})
                else:
                    self.indexed.append(doc["id"])
                    out.append({"success": True})
            if self.pause_after_first_batch:
                self.control["desired_state"] = "paused"
            return httpx.Response(200, text="\n".join(json.dumps(o) for o in out))
        raise AssertionError(f"unexpected call {req.method} {path}")

    def client(self):
        return httpx.AsyncClient(transport=httpx.MockTransport(self.handler))


@pytest.fixture(autouse=True)
def fresh_loop_state(monkeypatch):
    monkeypatch.setattr(indexer, "INDEX_CATCHUP_ENABLED", True)
    monkeypatch.setattr(indexer, "_next_retry_at", 0.0)
    monkeypatch.setattr(indexer, "_page_attempts", (None, 0))
    monkeypatch.setattr(indexer, "_catchup_held_since", None)


async def cycles(be, n):
    """Run n cycles the way the loop does: a failed one is simply repeated."""
    raised = []
    async with be.client() as c:
        for _ in range(n):
            try:
                await indexer._run_cycle(c)
            except Exception as e:
                raised.append(type(e).__name__)
    return raised


def row(i, ts="2026-12-01T00:00:00+00:00", **extra):
    return {"id": f"id-{i}", "updated_at": ts, "full_name": "Secret Name", **extra}


async def test_rows_sharing_a_timestamp_across_pages_are_all_indexed():
    be = FakeBackend([row(i) for i in range(5)], batch_size=2)
    async with be.client() as c:
        await indexer._run_cycle(c)
    assert be.indexed == [f"id-{i}" for i in range(5)]
    assert (be.control["cursor_updated_at"], be.control["cursor_naukri_id"]) == (row(0)["updated_at"], "id-4")
    assert be.finished[-1]["status"] == "ok"


async def test_rows_written_moments_ago_wait_for_the_next_cycle():
    be = FakeBackend([row(1), row(2, ts="2999-01-01T00:00:00+00:00")])
    async with be.client() as c:
        await indexer._run_cycle(c)
    assert be.indexed == ["id-1"]
    assert be.control["cursor_naukri_id"] == "id-1"


async def test_a_rejected_document_is_reported_without_candidate_data(caplog):
    be = FakeBackend([row(1), row(2)], reject=["id-1"])
    with caplog.at_level(logging.ERROR):
        async with be.client() as c:
            await indexer._run_cycle(c)
    assert be.indexed == ["id-2"]
    done = be.finished[-1]
    assert done["errors_count"] == 1 and done["first_error"] == "id-1: 400: bad field"
    assert "id-1" in caplog.text
    assert "Secret Name" not in caplog.text + json.dumps(be.finished)


async def test_a_malformed_row_does_not_block_the_rest():
    be = FakeBackend([row(1, skills=7), row(2)])
    async with be.client() as c:
        await indexer._run_cycle(c)
    assert be.indexed == ["id-2"]
    assert be.control["cursor_naukri_id"] == "id-2"
    assert "transform_failed: TypeError" in be.finished[-1]["first_error"]


async def test_pausing_mid_run_is_recorded_once_as_paused():
    be = FakeBackend([row(i) for i in range(4)], batch_size=2)
    be.pause_after_first_batch = True
    async with be.client() as c:
        await indexer._run_cycle(c)
    assert [f["status"] for f in be.finished] == ["paused_mid_run"]
    assert be.indexed == ["id-0", "id-1"]


async def test_a_failed_request_closes_the_run_and_keeps_the_cursor(monkeypatch):
    be = FakeBackend([row(1)])

    async def boom(*_a, **_k):
        raise httpx.ReadTimeout("slow")
    monkeypatch.setattr(indexer, "upsert_batch_detailed", boom)
    async with be.client() as c:
        with pytest.raises(httpx.ReadTimeout):
            await indexer._run_cycle(c)
    assert [f["status"] for f in be.finished] == ["error"]
    assert be.control["cursor_updated_at"] is None


async def test_loop_survives_failed_control_reads(monkeypatch):
    """The regression that matters: one failed read used to end the task."""
    be = FakeBackend([row(1)])
    be.fail_control_reads = 3
    slept, real_sleep = [], asyncio.sleep

    async def fast_sleep(sec):
        slept.append(sec)
        await real_sleep(0)
    monkeypatch.setattr(indexer.asyncio, "sleep", fast_sleep)
    client = be.client()
    monkeypatch.setattr(indexer.httpx, "AsyncClient", lambda *a, **k: client)
    task = asyncio.create_task(indexer.run_index_loop())
    try:
        for _ in range(500):
            if be.indexed:
                break
            await real_sleep(0.005)
        assert not task.done()
        assert be.indexed == ["id-1"]
        assert slept[:3] == [15, 30, 60]
        assert indexer.loop_age_sec() < 5
    finally:
        task.cancel()


async def test_missing_result_lines_count_as_failures():
    transport = httpx.MockTransport(lambda _r: httpx.Response(200, text='{"success":true}'))
    async with httpx.AsyncClient(transport=transport) as c:
        ok, failures = await typesense_client.upsert_batch_detailed(c, [{"id": "a"}, {"id": "b"}])
    assert ok == 1 and failures == [{"id": "b", "error": "no_result_line", "transient": True}]


# ── rejected documents are never lost, and never block ─────────────────────
OUT_OF_MEMORY = {"success": False, "code": 500, "error": "Rejecting write: running out of resource type: OUT_OF_MEMORY"}


async def test_a_rejected_document_is_stored_before_the_cursor_moves():
    be = FakeBackend([row(1), row(2)], reject=["id-1"])
    assert await cycles(be, 1) == []
    assert be.control["cursor_naukri_id"] == "id-2"
    assert be.failures["id-1"]["category"] == "rejected_by_search_index"


async def test_the_cursor_stays_when_a_failure_cannot_be_stored():
    be = FakeBackend([row(1), row(2)], reject=["id-1"])
    be.failure_store_down = True
    assert await cycles(be, 2) == ["HTTPStatusError"] * 2
    assert be.control["cursor_updated_at"] is None
    be.failure_store_down = False
    assert await cycles(be, 1) == []
    assert "id-1" in be.failures and be.control["cursor_naukri_id"] == "id-2"


async def test_a_whole_page_refused_with_http_200_does_not_move_the_cursor():
    """The defect: Typesense answers 200 while refusing every document."""
    be = FakeBackend([row(1), row(2)])
    be.outage = OUT_OF_MEMORY
    assert await cycles(be, 2) == ["PageHeld"] * 2
    assert be.control["cursor_updated_at"] is None and be.failures == {}
    be.outage = None
    assert await cycles(be, 1) == []
    assert be.indexed == ["id-1", "id-2"]


async def test_a_page_that_stays_refused_is_stored_and_passed():
    be = FakeBackend([row(1), row(2), row(3, ts="2026-12-02T00:00:00+00:00")], reject=["id-1", "id-2"])
    assert await cycles(be, 3) == ["PageHeld"] * 2
    assert set(be.failures) == {"id-1", "id-2"}
    assert be.indexed == ["id-3"]


async def test_one_temporary_error_in_a_page_repeats_the_page():
    be = FakeBackend([row(1), row(2)])
    real, calls = be.handler, []

    def flaky(req):
        if req.url.path.endswith("/documents/import") and not calls:
            calls.append(1)
            return httpx.Response(200, text=json.dumps({"success": True}) + "\n" + json.dumps(OUT_OF_MEMORY))
        return real(req)
    be.handler = flaky
    assert await cycles(be, 2) == ["PageHeld"]
    assert be.indexed == ["id-1", "id-2"] and be.failures == {}


@pytest.mark.parametrize("status", [503, 408])
async def test_typesense_down_keeps_the_cursor_and_stores_nothing(status):
    be = FakeBackend([row(1)])
    be.outage = status
    assert await cycles(be, 5) == ["HTTPStatusError"] * 5
    assert be.control["cursor_updated_at"] is None and be.failures == {}


async def test_a_restart_continues_from_the_stored_cursor(monkeypatch):
    be = FakeBackend([row(i) for i in range(4)], batch_size=2)
    be.pause_after_first_batch = True
    await cycles(be, 1)
    be.pause_after_first_batch, be.control["desired_state"] = False, "running"
    monkeypatch.setattr(indexer, "_page_attempts", (None, 0))   # memory is gone, the cursor is not
    await cycles(be, 1)
    assert be.indexed == ["id-0", "id-1", "id-2", "id-3"]


async def test_stored_failures_are_retried_resolved_and_cleaned_up():
    be = FakeBackend([row(1), row(2)], reject=["id-1"])
    await cycles(be, 1)
    be.reject.clear()
    be.failures["deleted-master"] = {}
    indexer._next_retry_at = 0.0
    await cycles(be, 1)
    assert be.failures == {}
    assert be.indexed == ["id-2", "id-1"]
    assert be.deleted == ["deleted-master"]


# ── switches ───────────────────────────────────────────────────────────────
async def test_an_old_backlog_waits_for_approval(monkeypatch):
    monkeypatch.setattr(indexer, "INDEX_CATCHUP_ENABLED", False)
    be = FakeBackend([row(1, ts="2026-10-22T00:00:00+00:00")])
    async with be.client() as c:
        assert await indexer._run_cycle(c) == indexer.HOLD_SLEEP_SEC
        assert await indexer._run_cycle(c) == indexer.HOLD_SLEEP_SEC
        assert be.imports == 0 and be.finished == []
        assert indexer.catchup_held_since() == "2026-10-22T00:00:00+00:00"
        be.catchup = "running"
        await indexer._run_cycle(c)
    assert be.indexed == ["id-1"] and indexer.catchup_held_since() is None


async def test_recent_rows_are_indexed_without_approval(monkeypatch):
    from datetime import datetime, timedelta, timezone
    monkeypatch.setattr(indexer, "INDEX_CATCHUP_ENABLED", False)
    be = FakeBackend([row(1, ts=(datetime.now(timezone.utc) - timedelta(hours=1)).isoformat())])
    await cycles(be, 1)
    assert be.indexed == ["id-1"]


async def test_a_paused_loop_does_nothing():
    be = FakeBackend([row(1)], state="paused")
    await cycles(be, 2)
    assert be.imports == 0


async def test_an_idle_cycle_writes_no_run_row():
    be = FakeBackend([])
    await cycles(be, 3)
    assert be.finished == []
