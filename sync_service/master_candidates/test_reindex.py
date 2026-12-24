"""Rules that keep a full reindex from harming the search recruiters use."""
import random

import pytest
from fastapi import HTTPException

from .pipeline import api, config, jobs, reindex
from .pipeline.reindex import NEW

GB = 1 << 30


def world(monkeypatch, *, alias="mc_a", docs=1000, estimate=1000, used=2 * GB, total=16 * GB, stored=None, aliases=None):
    calls = []

    async def ts(_c, method, path, **_):
        calls.append((method, path))
        if path == "/aliases":
            return {"aliases": aliases if aliases is not None else [{"name": reindex.TS_COLLECTION, "collection_name": alias}]}
        if path.startswith("/aliases/"):
            return {"collection_name": alias} if alias else None
        if path == "/metrics.json":
            return {"typesense_memory_resident_bytes": str(used), "system_memory_total_bytes": str(total), "system_memory_used_bytes": str(used)} if used else {}
        return {"num_documents": docs, "fields": []}

    async def select(_c, table, _p):
        return [{"key": k, "value": v} for k, v in (stored or {}).items()] if table == "pipeline_meta" else []

    async def rpc(_c, _name, *_):
        return estimate

    async def nothing(*_a, **_k):
        return None

    for name, f in (("_ts", ts), ("select", select), ("rpc", rpc), ("db_delete", nothing), ("insert", nothing)):
        monkeypatch.setattr(reindex, name, f)
    return calls


async def test_a_second_copy_must_fit_even_when_the_row_estimate_is_zero(monkeypatch):
    world(monkeypatch, estimate=0, used=4 * GB)
    p = await reindex.plan(None, "new_copy")
    assert p["people"] == 1000 and p["extra_bytes"] == 4 * GB
    assert "needs about 4.0 GB" in p["blockers"][0]


async def test_a_second_copy_needs_an_alias_known_memory_and_no_older_copy(monkeypatch):
    world(monkeypatch, alias=None)
    assert "fixed collection" in (await reindex.plan(None, "new_copy"))["blockers"][0]
    assert not (await reindex.plan(None, "in_place"))["blockers"]
    world(monkeypatch, used=0)
    assert "did not report its memory" in (await reindex.plan(None, "new_copy"))["blockers"][0]
    world(monkeypatch, stored={NEW: {"collection": "mc_b"}})
    assert "already exists" in (await reindex.plan(None, "new_copy"))["blockers"][0]
    world(monkeypatch)
    assert not (await reindex.plan(None, "new_copy"))["blockers"]


@pytest.mark.parametrize("aliases", [[{"name": "x", "collection_name": "mc_b"}], [{"name": "mc_b", "collection_name": "mc_a"}]])
async def test_a_collection_behind_any_alias_is_never_dropped(monkeypatch, aliases):
    calls = world(monkeypatch, stored={NEW: {"collection": "mc_b"}}, aliases=aliases)
    with pytest.raises(ValueError):
        await reindex.discard(None, "new")
    assert not [c for c in calls if c[0] == "DELETE"]


async def test_only_the_unused_copy_is_dropped(monkeypatch):
    calls = world(monkeypatch, stored={NEW: {"collection": "mc_b"}})
    assert await reindex.discard(None, "new") == "mc_b"
    assert [c for c in calls if c[0] == "DELETE"] == [("DELETE", "/collections/mc_b")]


async def test_writing_needs_the_server_switch_and_the_typed_word(monkeypatch):
    world(monkeypatch)
    assert config.REINDEX_ENABLED is False                      # the default
    body = {"mode": "in_place", "confirm": "REINDEX"}
    assert await api._reindex_target(body, "reindex", True) == {"mode": "in_place"}
    with pytest.raises(HTTPException) as off:
        await api._reindex_target(body, "reindex", False)
    assert off.value.status_code == 409
    monkeypatch.setattr(config, "REINDEX_ENABLED", True)
    with pytest.raises(HTTPException) as untyped:
        await api._reindex_target({"mode": "in_place", "confirm": "yes"}, "reindex", False)
    assert untyped.value.status_code == 422
    with pytest.raises(HTTPException) as unchecked:
        await api._reindex_target({"to": "new", "confirm": "SWITCH"}, "switch_index", False)
    assert unchecked.value.status_code == 409


def test_browser_settings_cannot_exceed_the_server_limits():
    s = jobs.clean_settings({"batch_size": 99999, "concurrency": 50, "rows_per_minute": 10**9}, "reindex")
    assert (s["batch_size"], s["concurrency"], s["rows_per_minute"]) == (config.REINDEX_MAX_BATCH, 1, config.REINDEX_MAX_PER_MINUTE)


async def test_one_bad_document_is_reported_but_a_refused_page_is_retried(monkeypatch):
    monkeypatch.setattr(reindex.indexer, "_build_docs", lambda rows: (rows, []))
    bad = {"id": "1", "error": "400: bad"}

    async def answer(_c, _n, docs):
        return len(docs) - len(refused), refused
    monkeypatch.setattr(reindex, "_import_docs", answer)
    refused = [bad]
    assert await reindex._write(None, "x", [{"id": str(i)} for i in range(50)]) == (49, [bad])
    refused = [{"id": str(i), "error": "400: bad"} for i in range(50)]
    with pytest.raises(reindex.IndexBusy):
        await reindex._write(None, "x", [{"id": str(i)} for i in range(50)])
    refused = [{**bad, "transient": True}]
    with pytest.raises(reindex.IndexBusy):
        await reindex._write(None, "x", [{"id": "1"}, {"id": "2"}])


def test_sample_covers_the_whole_walk_evenly():
    random.seed(1)
    sample, seen = [], 0
    for page in range(100):
        ids = [str(page * 100 + i) for i in range(100)]
        sample = reindex._keep_sample(sample, ids, seen)
        seen += 100
    late = sum(int(i) >= 5000 for i in sample)
    assert len(sample) == len(set(sample)) == reindex.SAMPLE and 70 < late < 130
