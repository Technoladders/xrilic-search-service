"""
sync_service/master_candidates/backfill/config.py

Settings specific to the portal_a backfill module. Reuses the shared
Supabase connection constants from ../config.py (SB_HEADERS, SUPABASE_REST,
SUPABASE_URL, HTTP_TIMEOUT_SUPABASE) rather than duplicating them -- this
module does not define its own Supabase client config.
"""

import os

SOURCE = "portal_a"

DEFAULT_BATCH_SIZE  = int(os.environ.get("MC_BACKFILL_BATCH_SIZE", "500"))
DEFAULT_CONCURRENCY = int(os.environ.get("MC_BACKFILL_CONCURRENCY", "5"))
# Master switch. false: nothing here can start, not even a run that was
# "running" before a restart.
ENABLED             = os.environ.get("MC_BACKFILL_ENABLED", "true").lower() == "true"
AUTO_RESUME         = os.environ.get("MC_BACKFILL_AUTO_RESUME", "true").lower() == "true"

# Server-side caps. Applied to API input AND to values read back from the
# control row: that row can still hold the concurrency of 20 which pushed the
# database into swap in October.
MAX_BATCH_SIZE  = int(os.environ.get("MC_BACKFILL_MAX_BATCH_SIZE", "500"))
MAX_CONCURRENCY = int(os.environ.get("MC_BACKFILL_MAX_CONCURRENCY", "5"))

# Rows one Start may process before the run pauses itself. 0 = no limit.
DEFAULT_MAX_ROWS = int(os.environ.get("MC_BACKFILL_MAX_ROWS_PER_RUN", "0"))
# 0 = no rate limit.
DEFAULT_ROWS_PER_MINUTE = int(os.environ.get("MC_BACKFILL_ROWS_PER_MINUTE", "0"))

# What to do when a merge would not change the master (see match.py):
#   off    - write anyway, as before
#   shadow - write anyway, but count what would have been skipped
#   on     - send only changed columns, or nothing
SKIP_UNCHANGED = os.environ.get("MC_SKIP_UNCHANGED", "shadow").lower()

# A newer search result shows a new title, company or other employment field. "false" keeps what master has and only
# fills empty fields (as before); "true" takes the newer values. Work history, contacts and skills of a full profile
# stay, and so does everything from a better source. That an older capture never replaces a newer one does not
# depend on this switch (match.py, merge_mode).
SEARCH_UPDATES_MASTER = os.environ.get("MC_SEARCH_UPDATES_MASTER", "false").lower() == "true"
# With "on": an unchanged person's freshness dates are still refreshed, at
# most this often, because each refresh is a write and a re-index.
FRESHNESS_MIN_HOURS = int(os.environ.get("MC_FRESHNESS_MIN_HOURS", "24"))

# -- Slow down / pause rules (throttle.py) ----------------------------------
BASELINE_PAGES        = 3       # pages that define normal speed
BASELINE_FLOOR_SEC    = 0.05    # seconds per row
SLOW_SLOWDOWN         = 2.0     # slower than this: add a delay between pages
PAUSE_SLOWDOWN        = 5.0     # slower than this: pause
PAUSE_SLOW_PAGES      = 5
PAUSE_ERROR_RATE      = 0.2
PAUSE_MIN_ERRORS      = 5
PAUSE_PRESSURE_CHECKS = 3
MAX_EXTRA_DELAY_SEC   = 60.0
DB_MAX_CONNECTION_SHARE = float(os.environ.get("MC_DB_MAX_CONNECTION_SHARE", "0.75"))
DB_MAX_DISK_WAITERS   = int(os.environ.get("MC_DB_MAX_DISK_WAITERS", "3"))
DB_MAX_LOCK_WAITERS   = int(os.environ.get("MC_DB_MAX_LOCK_WAITERS", "3"))

# Dry-run is capped small and deliberately runs synchronously within one
# HTTP request -- see backfill/api.py's dry_run handler.
DEFAULT_DRY_RUN_PAGES = 1
MAX_DRY_RUN_PAGES     = 5

# Single-claimant heartbeat: a claim older than this is considered dead and
# may be reclaimed by another instance (or this one, on a later watchdog tick).
CLAIM_STALE_AFTER_SEC = 120
CLAIM_WATCHDOG_INTERVAL_SEC = 30

# Per-chunk optimistic-concurrency retry (existing-master merge race).
MERGE_RETRY_ATTEMPTS = 5
MERGE_RETRY_BASE_DELAY_SEC = 0.05

# Number of lock shards for both the pre-resolution identity lock and the
# post-resolution master-id lock. Bounded so memory never grows with the
# number of distinct rows/masters a long backfill touches.
LOCK_SHARD_COUNT = 256

# Backoff after a failed page: 15 s, doubling to 5 min, then the run pauses.
CYCLE_ERROR_SLEEP_SEC     = 15
CYCLE_ERROR_MAX_SLEEP_SEC = 300
CYCLE_ERROR_LIMIT         = 10

# How often a running page saves its position. Fewer writes, and at most this
# much work is repeated after a crash.
CHECKPOINT_ROWS = 25
CHECKPOINT_SECONDS = 5
