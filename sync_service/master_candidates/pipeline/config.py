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


# Continuous Naukri -> master sync of newly captured people.
SYNC_ENABLED = _flag("MC_SYNC_ENABLED")
SYNC_CONCURRENCY = _int("MC_SYNC_CONCURRENCY", 1)
SYNC_ROWS_PER_MINUTE = _int("MC_SYNC_ROWS_PER_MINUTE", 120)
SYNC_IDLE_SEC = _int("MC_SYNC_IDLE_SEC", 30)

# Jobs an admin starts from the Candidate Pipeline page.
JOBS_ENABLED = _flag("MC_JOBS_ENABLED")
JOBS_IDLE_SEC = _int("MC_JOBS_IDLE_SEC", 10)
JOB_MAX_ROWS = _int("MC_JOB_MAX_ROWS", 5000)
JOB_MAX_BATCH = _int("MC_JOB_MAX_BATCH", 100)
JOB_MAX_CONCURRENCY = _int("MC_JOB_MAX_CONCURRENCY", 3)
JOB_DEFAULTS = {"max_rows": 500, "batch_size": 25, "concurrency": 1, "rows_per_minute": 120}

# Nightly inventory count and clean-up. Hour in Asia/Kolkata.
NIGHTLY_ENABLED = _flag("MC_PIPELINE_NIGHTLY_ENABLED")
NIGHTLY_HOUR = _int("MC_PIPELINE_NIGHTLY_HOUR", 3)
INVENTORY_PAGES = _int("MC_INVENTORY_PAGES", 4000)          # 32 MB of table per request
INVENTORY_PAUSE_SEC = _int("MC_INVENTORY_PAUSE_SEC", 2)
