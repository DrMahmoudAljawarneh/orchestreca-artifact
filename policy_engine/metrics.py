"""Lightweight in-process phase timings for the evaluation experiments.

The collector is disabled by default.  Set ``METRICS_ENABLED=1`` to record
one record per processed event.  Records are kept in a bounded deque and are
exposed through ``GET /metrics/events``; the benchmark harness resets the
collector at the start of each trial so that no per-event I/O is added to the
measured path.
"""

from __future__ import annotations

import os
import statistics
import threading
from collections import deque
from typing import Any, Deque, Dict, List, Optional


def _pct(values: List[float], q: float) -> Optional[float]:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return float(ordered[0])
    idx = min(len(ordered) - 1, max(0, int(round(q * (len(ordered) - 1)))))
    return float(ordered[idx])


class MetricsCollector:
    def __init__(self, maxlen: int = 200_000) -> None:
        self.enabled = os.getenv("METRICS_ENABLED", "0") == "1"
        self.ablate_duration = os.getenv("ABLATE_DURATION", "0") == "1"
        self.ablate_conflict = os.getenv("ABLATE_CONFLICT", "0") == "1"
        self.ablate_audit = os.getenv("ABLATE_AUDIT", "0") == "1"
        self.use_policy_cache = os.getenv("USE_POLICY_CACHE", "1") != "0"
        self._records: Deque[Dict[str, Any]] = deque(maxlen=maxlen)
        self._lock = threading.Lock()

    def record(self, **fields: Any) -> None:
        if not self.enabled:
            return
        with self._lock:
            self._records.append(fields)

    def reset(self) -> None:
        with self._lock:
            self._records.clear()

    def snapshot(self, reset: bool = False) -> Dict[str, Any]:
        with self._lock:
            records = list(self._records)
            if reset:
                self._records.clear()

        def stats(key: str) -> Dict[str, Optional[float]]:
            values = [float(r[key]) for r in records if r.get(key) is not None]
            if not values:
                return {"count": 0, "mean": None, "p50": None, "p95": None, "p99": None, "max": None}
            return {
                "count": len(values),
                "mean": statistics.mean(values),
                "p50": _pct(values, 0.50),
                "p95": _pct(values, 0.95),
                "p99": _pct(values, 0.99),
                "max": max(values),
            }

        phase_keys = ["lookup_ns", "eval_ns", "conflict_ns", "dispatch_ns", "total_ns"]
        return {
            "enabled": self.enabled,
            "config": {
                "ablate_duration": self.ablate_duration,
                "ablate_conflict": self.ablate_conflict,
                "ablate_audit": self.ablate_audit,
                "use_policy_cache": self.use_policy_cache,
            },
            "record_count": len(records),
            "phases": {key: stats(key) for key in phase_keys},
            "candidates": {
                "mean": (statistics.mean([r.get("n_candidates", 0) for r in records]) if records else None),
                "max": (max((r.get("n_candidates", 0) for r in records), default=None) if records else None),
            },
            "suppressed": {
                "mean": (statistics.mean([r.get("n_suppressed", 0) for r in records]) if records else None),
                "total": (sum(r.get("n_suppressed", 0) for r in records) if records else None),
            },
            "records": records,
        }


metrics = MetricsCollector()
