"""
sync_service/master_candidates/backfill/throttle.py

Decides when a running backfill must slow down or pause itself. Pure logic,
no I/O, so each rule can be tested directly.
"""
from statistics import median
from typing import Any, Optional

from . import config


class Throttle:
    def __init__(self) -> None:
        self.extra_delay = 0.0
        self._settings: Any = None
        self._samples: list[float] = []
        self._slow_streak = 0
        self._pressure_streak = 0

    def after_page(self, *, seconds: float, rows: int, errors: int, settings: Any) -> Optional[str]:
        """Record one page. Returns a reason to pause, or None.

        `settings` is anything that identifies batch size and concurrency:
        speed is only comparable between pages run the same way, so a change
        starts a new baseline."""
        if settings != self._settings:
            self._settings, self._samples, self._slow_streak = settings, [], 0
        if errors >= config.PAUSE_MIN_ERRORS and errors / rows >= config.PAUSE_ERROR_RATE:
            return f"{errors} of {rows} rows failed"
        per_row = seconds / rows
        if len(self._samples) < config.BASELINE_PAGES:
            self._samples.append(per_row)
            return None
        # The floor stops a run of near-instant pages from making ordinary ones look slow.
        ratio = per_row / max(median(self._samples), config.BASELINE_FLOOR_SEC)
        if ratio >= config.PAUSE_SLOWDOWN:
            return f"rows take {ratio:.1f}x longer than at the start"
        if ratio >= config.SLOW_SLOWDOWN:
            self._slow_streak += 1
            self.extra_delay = min(max(self.extra_delay * 2, 2.0), config.MAX_EXTRA_DELAY_SEC)
            if self._slow_streak >= config.PAUSE_SLOW_PAGES:
                return f"{self._slow_streak} slow pages in a row"
        else:
            self._slow_streak = 0
            self.extra_delay = self.extra_delay / 2 if self.extra_delay > 1 else 0.0
        return None

    @property
    def under_pressure(self) -> bool:
        return self._pressure_streak > 0

    def database_pressure(self, p: Optional[dict]) -> Optional[str]:
        """Check a pipeline_db_pressure() reading before a page. None = fine
        or unknown. Returns a reason after several bad readings in a row."""
        if not p:
            return None
        why = None
        if p["connections"] >= p["max_connections"] * config.DB_MAX_CONNECTION_SHARE:
            why = f"{p['connections']} of {p['max_connections']} database connections in use"
        elif p["waiting_on_disk"] >= config.DB_MAX_DISK_WAITERS:
            why = f"{p['waiting_on_disk']} queries waiting for disk"
        elif p["waiting_on_locks"] >= config.DB_MAX_LOCK_WAITERS:
            why = f"{p['waiting_on_locks']} queries waiting for locks"
        if not why:
            self._pressure_streak = 0
            return None
        self._pressure_streak += 1
        self.extra_delay = min(max(self.extra_delay * 2, 5.0), config.MAX_EXTRA_DELAY_SEC)
        return why if self._pressure_streak >= config.PAUSE_PRESSURE_CHECKS else None


def rate_limit_delay(rows: int, seconds: float, rows_per_minute: Optional[int]) -> float:
    """How long to wait so that `rows` stay within the per-minute limit."""
    return max(0.0, rows * 60 / rows_per_minute - seconds) if rows_per_minute else 0.0
