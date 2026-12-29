"""
sync_service/master_candidates/test_sync_lanes.py

What the sync worker does next: new captures, then due retries, then history.
"""
import asyncio

import pytest
from fastapi import HTTPException

from master_candidates.pipeline import api, config, sync

FINE = {"connections": 10, "max_connections": 90, "waiting_on_disk": 0, "waiting_on_locks": 0}
BUSY = {**FINE, "waiting_on_disk": 9}


class World:
    def __init__(self, monkeypatch):
        self.live, self.old, self.due, self.pressure = [], [], [], FINE
        self.state, self.done, self.calls, self.fail, self.seconds = "running", [], [], 0, 0.0
        self.clock = 1000.0
        monkeypatch.setattr(sync, "rpc", self.rpc)
        monkeypatch.setattr(sync, "sync_rows", self.sync_rows)
        monkeypatch.setattr(sync, "read_db_pressure", self.read)
        monkeypatch.setattr(sync.failures, "due", self.get_due)
        monkeypatch.setattr(sync.time, "monotonic", lambda: self.clock)
        monkeypatch.setattr(config, "HISTORY_ENABLED", True)

    async def rpc(self, _c, name, args=None):
        self.calls.append((name, args))
        if name == "pipeline_sync_claim":
            rows, kind = (self.live[:50], "live") if self.state == "running" else ([], "live")
            if not rows and args["p_history_limit"]:
                rows, kind = self.old[:args["p_history_limit"]], "history"
            return {"state": self.state, "kind": kind if rows else "live", "rows": rows, "rows_per_minute": 60}

    async def read(self, _c):
        return self.pressure

    async def get_due(self, _c, _stage, _n):
        return self.due

    async def sync_rows(self, _c, rows, *, mode, method, concurrency):
        self.done.append((method, mode, len(rows)))
        self.clock += self.seconds or len(rows) * 0.5
        for lane in (self.live, self.old):
            lane[:] = [r for r in lane if r not in rows]
        return [{"id": r["id"], "outcome": "failed" if i < self.fail else "updated"} for i, r in enumerate(rows)]

    def paused(self):
        return [a["p_actor_name"] for n, a in self.calls if n == "pipeline_set_switch" and a["p_process"] == "sync_history" and not a["p_on"]]


@pytest.fixture
def world(monkeypatch):
    return World(monkeypatch)


def people(n, tag="x"):
    return [{"id": f"{tag}{i}"} for i in range(n)]


async def test_order_new_then_retries_then_history(world):
    world.live, world.old, world.due = people(60, "n"), people(25, "h"), ["f1"]
    lanes = sync.Lanes()
    for _ in range(4):
        await lanes.cycle(None)
    assert world.done == [("pipeline_sync", "live", 50), ("pipeline_sync", "live", 10), ("retry", "live", 1), ("history", "backfill", 10)]


async def test_a_new_capture_is_not_held_up_by_the_speed_limit_of_history(world):
    world.old, lanes = people(30, "h"), sync.Lanes()
    lanes.next_retry = 9e9
    assert await lanes.cycle(None) == 5.0           # 10 people at 60 a minute took 5 s
    world.live = people(1, "n")
    await lanes.cycle(None)                         # looks again before history may continue
    assert [d[0] for d in world.done] == ["history", "pipeline_sync"]
    await lanes.cycle(None)
    assert len(world.done) == 2 and world.calls[-1][1]["p_history_limit"] == 0
    world.clock += 10
    await lanes.cycle(None)
    assert world.done[-1][0] == "history"


async def test_live_switch_off_retries_nothing_but_history_has_its_own(world):
    world.state, world.live, world.due, world.old = "paused", people(3), ["f1"], people(3, "h")
    await sync.Lanes().cycle(None)
    assert world.done == [("history", "backfill", 3)]


async def test_history_is_off_by_default(world, monkeypatch):
    monkeypatch.setattr(config, "HISTORY_ENABLED", False)
    world.old = people(3, "h")
    assert await sync.Lanes().cycle(None) == config.SYNC_IDLE_SEC and world.done == []


async def test_a_busy_database_pauses_history_but_only_slows_live_work(world):
    world.pressure, world.old, lanes = BUSY, people(30, "h"), sync.Lanes()
    for _ in range(4):
        await lanes.cycle(None)
        world.clock += 1000
    assert world.done == [] and len(world.paused()) >= 1 and "waiting for disk" in world.paused()[0]
    world.live = people(2, "n")
    for _ in range(5):
        assert await lanes.cycle(None) > 0
    assert world.done == []                         # still waits
    world.pressure = FINE
    await lanes.cycle(None)
    assert world.done == [("pipeline_sync", "live", 2)]


async def test_failures_pause_history(world):
    world.old, world.fail = people(10, "h"), 5
    await sync.Lanes().cycle(None)
    assert world.paused() == ["Paused by itself: 5 of 10 rows failed"]


async def test_history_getting_slow_pauses_itself(world):
    world.old, lanes = people(200, "h"), sync.Lanes()
    for _ in range(12):
        await lanes.cycle(None)
        world.clock += 100
    world.seconds = 60.0
    await lanes.cycle(None)
    assert "longer than at the start" in world.paused()[0]


@pytest.mark.parametrize("body", [{"a_day": 99999, "a_minute": 10}, {"a_day": 100, "a_minute": 0}, {"a_day": True, "a_minute": 10},
                                  {"a_day": 100, "a_minute": 10, "from": "21:15"}, {"a_day": 100, "a_minute": 10, "from": "25:00", "to": "01:00"}])
def test_limits_outside_the_caps_are_refused(monkeypatch, body):
    async def body_of(_r):
        return body
    monkeypatch.setattr(api, "body_of", body_of)
    with pytest.raises(HTTPException) as e:
        asyncio.run(api.history_limits(None, "u"))
    assert e.value.status_code == 422
