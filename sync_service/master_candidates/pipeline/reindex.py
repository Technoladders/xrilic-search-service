"""
sync_service/master_candidates/pipeline/reindex.py

Rewrites the whole search index, in one of two ways:

  in_place - every document is written again into the collection search uses.
             Search stays available. Documents of deleted people remain.
  new_copy - a second collection is filled next to the live one and checked.
             Search moves to it only when an admin asks (job "switch_index"),
             and can be moved back the same way.

Both walk master_candidates by (updated_at, id), like live indexing. Someone
changed during the walk moves to its end and is written again, so a finished
walk is complete up to its last position. Before and after search moves, the
same walk continues in the target from that position: nothing that changed in
between is missed.

new_copy needs search to use an alias (MC_COLLECTION_NAME names an alias, not
a collection). Typesense resolves an alias on DELETE too and would drop the
collection behind it, so collections are only ever dropped by their real name
and never while any alias points at them.
"""
import logging
import random
from collections import Counter
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx

from .. import indexer
from ..config import HTTP_TIMEOUT_TYPESENSE, INDEX_SETTLE_SEC, TS_COLLECTION, TS_HEADERS, TYPESENSE_BASE
from ..state import read_control
from ..typesense_client import _import_docs
from . import config, documents
from .db import delete as db_delete, insert, rpc, select

logger = logging.getLogger(__name__)

SAMPLE = 200          # people checked one by one in a new copy
MAX_REFUSED = 500     # more refused documents than this is a fault in the build, not in the documents
NEW, PREVIOUS = "search_copy_new", "search_copy_previous"
SLICES = 64


class IndexBusy(httpx.HTTPError):
    """The search index refused documents for a reason that may pass."""


# ── Typesense ──────────────────────────────────────────────────────────────
async def _ts(client: httpx.AsyncClient, method: str, path: str, *, missing_ok: bool = False, **kw: Any) -> Any:
    r = await client.request(method, f"{TYPESENSE_BASE}{path}", headers=TS_HEADERS, timeout=kw.pop("timeout", HTTP_TIMEOUT_TYPESENSE), **kw)
    if missing_ok and r.status_code == 404:
        return None
    r.raise_for_status()
    return r.json()


async def alias_target(client: httpx.AsyncClient) -> str | None:
    """The collection behind MC_COLLECTION_NAME, or None when that is itself a collection."""
    a = await _ts(client, "GET", f"/aliases/{TS_COLLECTION}", missing_ok=True)
    return a["collection_name"] if a else None


async def collection(client: httpx.AsyncClient, name: str) -> dict | None:
    return await _ts(client, "GET", f"/collections/{name}", missing_ok=True)


async def memory(client: httpx.AsyncClient) -> dict[str, int | None]:
    m = await _ts(client, "GET", "/metrics.json", missing_ok=True) or {}
    used = int(m.get("typesense_memory_resident_bytes") or m.get("typesense_memory_active_bytes") or 0) or None
    free = int(m["system_memory_total_bytes"]) - int(m["system_memory_used_bytes"]) if m.get("system_memory_total_bytes") else None
    return {"used": used, "limit": config.TS_MEMORY_LIMIT_MB * 1048576, "server_free": free}


# ── What is stored about the copies ────────────────────────────────────────
async def copies(client: httpx.AsyncClient) -> dict[str, dict | None]:
    rows = await select(client, "pipeline_meta", {"select": "key,value", "key": f"in.({NEW},{PREVIOUS})"})
    found = {r["key"]: r["value"] for r in rows}
    return {"new": found.get(NEW), "previous": found.get(PREVIOUS)}


async def _remember(client: httpx.AsyncClient, key: str, value: dict | None) -> None:
    if value is None:
        await db_delete(client, "pipeline_meta", {"key": f"eq.{key}"})
    else:
        await insert(client, "pipeline_meta", {"key": key, "value": value, "updated_at": datetime.now(timezone.utc).isoformat()}, upsert=True)


async def plan(client: httpx.AsyncClient, mode: str) -> dict[str, Any]:
    """What a run would do, and everything that stands in its way."""
    target = await alias_target(client)
    live = await collection(client, target or TS_COLLECTION)
    mem = await memory(client)
    # The database's own estimate can be old or 0; what is already indexed is the least there is to do.
    people = max(await rpc(client, "pipeline_master_estimate") or 0, (live or {}).get("num_documents") or 0)
    blockers = []
    if not live:
        blockers.append("The search collection was not found.")
    extra = None
    if mode == "new_copy":
        # The second copy needs about what the search server uses now; it may hold other collections too, so this is on the safe side.
        extra = round(mem["used"] * max(people / max((live or {}).get("num_documents") or people or 1, 1), 1)) if mem["used"] else None
        if not target:
            blockers.append("Search still uses a fixed collection. The one-time alias step in the runbook comes first.")
        if extra is None:
            blockers.append("The search server did not report its memory, so it is not known whether a second copy fits.")
        elif mem["used"] + extra > mem["limit"] * 0.9:
            blockers.append(f"A second copy needs about {extra / 1073741824:.1f} GB. The search server uses {mem['used'] / 1073741824:.1f} of {mem['limit'] / 1073741824:.1f} GB.")
        elif mem["server_free"] is not None and extra > mem["server_free"] * 0.8:
            blockers.append(f"A second copy needs about {extra / 1073741824:.1f} GB, but the server has only {mem['server_free'] / 1073741824:.1f} GB free.")
        c = await copies(client)
        if c["new"]:
            blockers.append(f"A copy already exists ({c['new']['collection']}). Move search to it or remove it first.")
        if c["previous"]:
            blockers.append(f"The previous copy ({c['previous']['collection']}) still exists. Remove it first.")
    return {"people": people, "documents": (live or {}).get("num_documents"), "collection": target or TS_COLLECTION, "alias": TS_COLLECTION if target else None,
            "memory": mem, "extra_bytes": extra, "blockers": blockers}


# ── The walk ───────────────────────────────────────────────────────────────
def _settled() -> str:
    return (datetime.now(timezone.utc) - timedelta(seconds=INDEX_SETTLE_SEC)).isoformat()


async def _write(client: httpx.AsyncClient, name: str, rows: list[dict]) -> tuple[int, list[dict]]:
    """Returns (written, refused for good). Raises when the server is the problem."""
    docs, refused = indexer._build_docs(rows)
    ok, failed = await _import_docs(client, name, docs)
    if any(f.get("transient") for f in failed) or (len(docs) >= 20 and ok == 0):
        raise IndexBusy(f"{len(failed)} of {len(docs)} documents refused: {failed[0]['error']}")
    return ok, refused + failed


async def _masters(client: httpx.AsyncClient, ids: list[str], columns: str) -> list[dict]:
    rows: list[dict] = []
    for i in range(0, len(ids), 100):
        rows += await select(client, "master_candidates", {"select": columns, "id": f"in.({','.join(ids[i:i + 100])})"})
    return rows


async def walk(run: Any, name: str, pos: dict, *, limit: int | None = None, until: str | None = None) -> bool:
    """Write everyone after pos into `name`. True when the end was reached, False at `limit`.

    `until`: go on until everything that changed before this time is written."""
    size = run.job["settings"]["batch_size"]
    done = 0
    while True:
        await run.before_batch()
        horizon = _settled()
        n = min(size, limit - done) if limit is not None else size
        if n <= 0:
            return False
        started = datetime.now()

        async def step() -> tuple[list[dict], int, list[dict]]:
            # Read and written together: a repeated attempt must not write an old reading over what live indexing wrote meanwhile.
            page = await indexer._fetch_updated_since(run.client, pos.get("after"), pos.get("after_id"), horizon, n)
            return (page, *(await _write(run.client, name, page) if page and not run.job["dry_run"] else (0, [])))
        rows, ok, refused = await run.attempt(step)
        if not rows:
            if until and horizon < until:      # what changed just before the move is not readable yet
                await run.breathe(5)
                continue
            return True
        if run.job["dry_run"]:
            docs, refused = indexer._build_docs(rows)
            there = await documents.fetch(run.client, [d["id"] for d in docs])
            states = Counter(documents.state(there.get(d["id"]), d.get("source_updated_at")) for d in docs)
            counts = {"created": states["missing"], "updated": states["stale"] + states["undated"], "unchanged": states["available"]}
        else:
            counts = {"updated": ok}
            if name == TS_COLLECTION:
                from . import failures
                await failures.record(run.client, "index", refused)
            else:
                pos["refused"] = pos.get("refused", []) + [f["id"] for f in refused]
                if len(pos["refused"]) > MAX_REFUSED:
                    raise RuntimeError(f"more than {MAX_REFUSED} documents were refused: {refused[0]['error']}")
            pos["sample"] = _keep_sample(pos.get("sample", []), [str(r["id"]) for r in rows], pos.get("seen", 0))
        pos["seen"] = pos.get("seen", 0) + len(rows)
        pos["after"], pos["after_id"] = rows[-1]["updated_at"], str(rows[-1]["id"])
        done += len(rows)
        await run.save(pos, {"processed": len(rows), "failed": len(refused), **counts}, note=pos.get("note"))
        await run.pace(len(rows), (datetime.now() - started).total_seconds(), len(refused))


def _keep_sample(sample: list[str], ids: list[str], seen: int) -> list[str]:
    """An even random choice over the whole walk (reservoir sampling)."""
    for k, i in enumerate(ids, start=seen + 1):
        if len(sample) < SAMPLE:
            sample.append(i)
        elif (j := random.randrange(k)) < SAMPLE:
            sample[j] = i
    return sample


# ── Job "reindex" ──────────────────────────────────────────────────────────
async def reindex(run: Any) -> str:
    client, job = run.client, run.job
    pos, mode = job["position"] or {}, job["target"]["mode"]
    if job["dry_run"] or mode == "in_place":
        left = job["settings"]["max_rows"] - job["processed"]
        end = await walk(run, TS_COLLECTION, pos, limit=left)
        if job["dry_run"]:
            return "Test run: read and compared, nothing written."
        if end:
            await db_delete(client, "pipeline_index_gaps", {"found_at": f"lt.{job['created_at']}"})
        return "Every document was written again." if end else f"Stopped at the limit of {job['settings']['max_rows']:,}."

    if not pos.get("collection"):
        p = await plan(client, mode)
        if p["blockers"]:
            raise RuntimeError(" ".join(p["blockers"]))
        base = p["collection"].split("_r2")[0]
        pos.update(collection=f"{base}_r{datetime.now(timezone.utc):%Y%m%d%H%M%S}", source=p["collection"], note="Filling the new copy")
        await run.save(pos, {})      # before creating it: a crash in between must not leave an unknown collection
    name = pos["collection"]
    if not await collection(client, name):
        # Fields, synonyms and curation rules of the live collection; no documents.
        await _ts(client, "POST", f"/collections?src_name={pos['source']}", json={"name": name}, timeout=60)
    await _remember(client, NEW, {"collection": name, "job_id": job["id"], "ready": False, "checks": []})
    await walk(run, name, pos)
    if pos.get("refused"):           # once more, now that the rest is in
        ids = pos["refused"]
        still = []
        for i in range(0, len(ids), 15):      # fewer than _write takes for a server problem when all are refused
            rows = await run.attempt(lambda: _masters(client, ids[i:i + 15], indexer.SELECT_COLUMNS))
            still += [f["id"] for f in (await run.attempt(lambda: _write(client, name, rows)))[1]] if rows else []
        pos["refused"] = still
    pos["note"] = "Checking the new copy"
    await run.save(pos, {}, note=pos["note"])
    checks = await validate(run, name, pos)
    ready = all(c["ok"] for c in checks)
    await _remember(client, NEW, {"collection": name, "job_id": job["id"], "ready": ready, "checks": checks, "built_at": datetime.now(timezone.utc).isoformat(),
                                  "documents": (await collection(client, name))["num_documents"], "after": pos["after"], "after_id": pos["after_id"],
                                  "refused": pos.get("refused", [])})
    return "The new copy is complete and passed every check. Search still uses the old one." if ready else \
        "The new copy did not pass every check, so search cannot be moved to it. " + " ".join(c["text"] for c in checks if not c["ok"])


async def count_people(run: Any) -> int:
    edges = [f"{i * 256 // SLICES:02x}000000-0000-0000-0000-000000000000" for i in range(SLICES)] + [None]
    total = 0
    for a, b in zip(edges, edges[1:]):
        total += await run.attempt(lambda: rpc(run.client, "pipeline_master_count", {"p_from": a, "p_to": b}))
        await run.save(None, {}, note="Counting people for the check")
    return total


async def validate(run: Any, name: str, pos: dict) -> list[dict]:
    client, live_name = run.client, pos["source"]
    new, live = await collection(client, name), await collection(client, live_name)
    people, refused = await count_people(run), len(pos.get("refused", []))
    checks = []

    def check(title: str, ok: bool, text: str) -> None:
        checks.append({"name": title, "ok": bool(ok), "text": text})

    missing = people - new["num_documents"]
    # People can be added or removed while this runs, so a small difference is normal.
    check("Everyone is there", abs(missing) <= max(20, people * 0.001), f"{new['num_documents']:,} documents for {people:,} people.")
    check("Refused documents", refused <= people * 0.0005, f"{refused} documents were refused.")
    lost = {f["name"] for f in live["fields"]} - {f["name"] for f in new["fields"]}
    check("Same searchable fields", not lost, "All fields are present." if not lost else f"Missing fields: {', '.join(sorted(lost))}.")
    sample = pos.get("sample", [])
    updated = {r["id"]: r["updated_at"] for r in await _masters(client, sample, "id,updated_at")}
    docs = await documents.fetch(client, list(updated), collection=name)
    absent = [i for i in updated if i not in docs]
    check("Random people", sample and not absent, f"{len(updated) - len(absent)} of {len(updated)} randomly chosen people were found.")
    words = Counter()
    for d in (await documents.fetch(client, list(updated), "id,skills", collection=live_name)).values():
        words.update(s for s in d.get("skills") or [] if len(s) > 2)
    worse = []
    for w, _ in words.most_common(5):
        r = await _ts(client, "POST", "/multi_search", json={"searches": [
            {"collection": c, "q": w, "query_by": "skills_text", "per_page": 0} for c in (live_name, name)]})
        old_n, new_n = (x.get("found", 0) for x in r["results"])
        if new_n < old_n * 0.95:
            worse.append(f"{w}: {new_n:,} instead of {old_n:,}")
    check("Same search results", words and not worse, f"Compared {min(5, len(words))} common skills." if not worse else "Fewer results for " + "; ".join(worse) + ".")
    return checks


# ── Job "switch_index" ─────────────────────────────────────────────────────
async def switch_index(run: Any) -> str:
    """Move search to the other copy. Works in both directions."""
    client, pos = run.client, run.job["position"] or {}
    if not pos:
        c = (await copies(client))[run.job["target"]["to"]]
        if not c or (run.job["target"]["to"] == "new" and not c.get("ready")):
            raise RuntimeError("There is no checked copy to move to.")
        current = await alias_target(client)
        if not current:
            raise RuntimeError("Search still uses a fixed collection, not an alias.")
        if not await collection(client, c["collection"]):
            raise RuntimeError("That copy no longer exists.")
        pos = {"phase": "before", "collection": c["collection"], "current": current, "after": c["after"], "after_id": c.get("after_id"),
               "refused": c.get("refused", []), "note": "Adding the latest changes to the other copy"}
        await run.save(pos, {}, note=pos["note"])
    name = pos["collection"]
    if pos["phase"] == "before":
        await walk(run, name, pos)
        control = await read_control(client, indexer.PROCESS)
        # Up to here live indexing has written the copy that is now left behind. Switching back continues from this position.
        await _remember(client, PREVIOUS, {"collection": pos["current"], "after": control.cursor_updated_at, "after_id": control.cursor_naukri_id,
                                           "ready": True, "left_at": datetime.now(timezone.utc).isoformat(), "checks": []})
        pos.update(phase="after", note="Adding what changed during the move")
        await run.save(pos, {}, note=pos["note"])           # from here on a pause or cancel is refused
        await _ts(client, "PUT", f"/aliases/{TS_COLLECTION}", json={"collection_name": name})
        pos["switched_at"] = datetime.now(timezone.utc).isoformat()
        logger.warning(f"[mc-jobs] search moved from {pos['current']} to {name}")
    elif await alias_target(client) != name:                # the service stopped between saving and moving
        await _ts(client, "PUT", f"/aliases/{TS_COLLECTION}", json={"collection_name": name})
    pos.setdefault("switched_at", datetime.now(timezone.utc).isoformat())
    run.must_finish = True
    await walk(run, name, pos, until=pos["switched_at"])
    if pos.get("refused"):                                  # the live index retries these from now on
        from . import failures
        await failures.record(client, "index", [{"id": i, "error": "404: refused while the copy was built"} for i in pos["refused"]])
    await db_delete(client, "pipeline_index_gaps", {"found_at": f"lt.{pos['switched_at']}"})      # they described the other copy
    await _remember(client, NEW, None)
    return f"Search now uses {name}. The previous copy {pos['current']} is kept until you remove it."


async def discard(client: httpx.AsyncClient, which: str) -> str:
    """Drop a copy search does not use. Raises ValueError with the reason if it must stay."""
    c = (await copies(client))[which]
    if not c:
        raise ValueError("There is no such copy.")
    name = c["collection"]
    aliases = (await _ts(client, "GET", "/aliases")).get("aliases") or []
    if name == TS_COLLECTION or any(a["name"] == name or a["collection_name"] == name for a in aliases):
        raise ValueError("Search uses this collection, so it cannot be removed.")
    await _ts(client, "DELETE", f"/collections/{name}", missing_ok=True, timeout=120)
    await _remember(client, NEW if which == "new" else PREVIOUS, None)
    logger.warning(f"[mc-pipeline] collection {name} removed")
    return name
