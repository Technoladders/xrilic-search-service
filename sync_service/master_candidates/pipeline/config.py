"""
sync_service/master_candidates/pipeline/config.py

Switches and limits of the candidate pipeline. Everything that runs by itself
is off by default, and each also needs its control row (mc_process_control)
set to running, so neither a deploy nor a database change alone starts it.
"""
import os


def _flag(name: str, default: str = "false") -> bool:
    return os.environ.get(name, default).lower() == "true"


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, str(default)))


# The page shows everything and changes nothing: every route that changes something refuses, and main.py starts
# neither the index loop nor the sync and job workers, whatever the other switches say.
READ_ONLY = _flag("MC_PIPELINE_READ_ONLY")

# Continuous Naukri -> master sync of newly captured people.
SYNC_ENABLED = _flag("MC_SYNC_ENABLED")
SYNC_CONCURRENCY = _int("MC_SYNC_CONCURRENCY", 1)
SYNC_ROWS_PER_MINUTE = _int("MC_SYNC_ROWS_PER_MINUTE", 120)
SYNC_IDLE_SEC = _int("MC_SYNC_IDLE_SEC", 30)

# People from before tracking began. The same worker does them, only when nobody newly captured waits, so the two
# never work on one person at once. Hours, daily limit and speed are set in the database (page or SQL); these are caps.
HISTORY_ENABLED = _flag("MC_HISTORY_ENABLED")
HISTORY_BATCH = _int("MC_HISTORY_BATCH", 10)                # a new capture waits at most this long
HISTORY_MAX_PER_DAY = _int("MC_HISTORY_MAX_PER_DAY", 15000)
HISTORY_MAX_PER_MINUTE = _int("MC_HISTORY_MAX_PER_MINUTE", 120)

# Jobs an admin starts from the Candidate Pipeline page.
JOBS_ENABLED = _flag("MC_JOBS_ENABLED")
JOBS_IDLE_SEC = _int("MC_JOBS_IDLE_SEC", 10)
JOB_MAX_ROWS = _int("MC_JOB_MAX_ROWS", 5000)
JOB_MAX_BATCH = _int("MC_JOB_MAX_BATCH", 100)
JOB_MAX_CONCURRENCY = _int("MC_JOB_MAX_CONCURRENCY", 3)
JOB_DEFAULTS = {"max_rows": 500, "batch_size": 25, "concurrency": 1, "rows_per_minute": 120}

# Rewriting the whole search index. Test runs only need MC_JOBS_ENABLED; everything that writes needs this too.
REINDEX_ENABLED = _flag("MC_REINDEX_ENABLED")
REINDEX_MAX_BATCH = _int("MC_REINDEX_MAX_BATCH", 500)
REINDEX_MAX_PER_MINUTE = _int("MC_REINDEX_MAX_PER_MINUTE", 12000)
REINDEX_DEFAULTS = {"max_rows": 1000, "batch_size": 200, "concurrency": 1, "rows_per_minute": 3000}
TS_MEMORY_LIMIT_MB = _int("MC_TS_MEMORY_LIMIT_MB", 6144)    # the container limit in docker-compose.yml

# Nightly inventory count and clean-up. Hour in Asia/Kolkata.
NIGHTLY_ENABLED = _flag("MC_PIPELINE_NIGHTLY_ENABLED")
NIGHTLY_HOUR = _int("MC_PIPELINE_NIGHTLY_HOUR", 3)
INVENTORY_PAGES = _int("MC_INVENTORY_PAGES", 4000)          # 32 MB of table per request
INVENTORY_PAUSE_SEC = _int("MC_INVENTORY_PAUSE_SEC", 2)

# "true" once CP12 (indexes for the rare completeness classes) is applied: their lists then work without a date.
CLASS_INDEXES = _flag("MC_CLASS_INDEXES")
