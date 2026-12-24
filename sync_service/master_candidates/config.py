"""
sync_service/master_candidates/config.py

Centralized settings for the master_candidates pipeline. Reads env vars the
docker-compose.yml is going to inject. Matches the pattern used in main.py.
"""

import os


# ── Supabase (reused from main service) ────────────────────────────────────
SUPABASE_URL         = os.environ["SUPABASE_URL"]
SUPABASE_SERVICE_KEY = os.environ["SUPABASE_SERVICE_KEY"]
SUPABASE_REST        = f"{SUPABASE_URL}/rest/v1"
SB_HEADERS = {
    "apikey":        SUPABASE_SERVICE_KEY,
    "Authorization": f"Bearer {SUPABASE_SERVICE_KEY}",
    "Content-Type":  "application/json",
}

# ── Typesense (reused, but different collection than Zive-X) ──────────────
TYPESENSE_HOST    = os.environ.get("TYPESENSE_HOST", "typesense")
TYPESENSE_PORT    = int(os.environ.get("TYPESENSE_PORT", "8108"))
TYPESENSE_API_KEY = os.environ["TYPESENSE_API_KEY"]
TYPESENSE_BASE    = f"http://{TYPESENSE_HOST}:{TYPESENSE_PORT}"
TS_HEADERS = {
    "X-TYPESENSE-API-KEY": TYPESENSE_API_KEY,
    "Content-Type":        "application/json",
}
TS_COLLECTION = os.environ.get("MC_COLLECTION_NAME", "master_candidates_v1")
# Set once, when MC_COLLECTION_NAME becomes an alias: the collection it first points at.
TS_ALIAS_FIRST_TARGET = os.environ.get("MC_ALIAS_FIRST_TARGET", "")

# Dedicated suggestion/autocomplete collection — deliberately separate from
# TS_COLLECTION so autocomplete never queries the 1M+ candidate collection at
# request time (see suggestions_aggregator.py / suggestions_api.py). Point
# this at a "_dev" name while developing/testing; the production collection
# name is only used once rollout is explicitly approved.
TS_SUGGESTIONS_COLLECTION = os.environ.get(
    "MC_SUGGESTIONS_COLLECTION_NAME", "master_candidate_suggestions_v1"
)

# ── Webhook / admin auth (reused from main service) ────────────────────────
WEBHOOK_SECRET = os.environ["WEBHOOK_SECRET"]
ADMIN_SECRET   = os.environ["ADMIN_SECRET"]

# ── Feature flags ──────────────────────────────────────────────────────────
INGEST_ENABLED = os.environ.get("MC_INGEST_ENABLED", "true").lower() == "true"
INDEX_ENABLED  = os.environ.get("MC_INDEX_ENABLED",  "true").lower() == "true"

# ── Poll / batch defaults (override via mc_process_control table) ──────────
DEFAULT_POLL_INTERVAL_SEC = int(os.environ.get("MC_POLL_INTERVAL_SEC", "60"))
DEFAULT_BATCH_SIZE        = int(os.environ.get("MC_BATCH_SIZE", "500"))
DEFAULT_CONCURRENCY       = int(os.environ.get("MC_CONCURRENCY", "10"))

# Rows younger than this are left for the next cycle, so a transaction that
# commits late can't fall behind the index cursor (see indexer.py).
INDEX_SETTLE_SEC = int(os.environ.get("MC_INDEX_SETTLE_SEC", "30"))

# A backlog whose oldest row is older than this is a historical catch-up, not
# live indexing. It waits until an admin allows it (control row
# 'index_catchup' = running) or MC_INDEX_CATCHUP_ENABLED=true, so a deploy
# after a long outage cannot start a mass re-index by itself.
INDEX_CATCHUP_ENABLED     = os.environ.get("MC_INDEX_CATCHUP_ENABLED", "false").lower() == "true"
INDEX_CATCHUP_AFTER_HOURS = int(os.environ.get("MC_INDEX_CATCHUP_AFTER_HOURS", "24"))

# ── Timeouts ───────────────────────────────────────────────────────────────
HTTP_TIMEOUT_SUPABASE = 30.0
HTTP_TIMEOUT_TYPESENSE = 20.0

# ── Public base URL (used to build absolute avatar-proxy links) ────────────
# No such var existed before; sync.xrilic.ai was only documented as a comment
# in docker-compose.yml describing what Nginx Proxy Manager routes here — this
# makes it available to application code, with that exact value as the default.
PUBLIC_BASE_URL = os.environ.get("PUBLIC_BASE_URL", "https://sync.xrilic.ai").rstrip("/")