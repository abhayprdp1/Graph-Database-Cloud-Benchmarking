"""
runner.py
─────────
Core benchmarking engine used by every platform's bench_*.py script.

Provides:
  • timed_query()      – execute a single query and return latency (ms)
  • warm_up()          – run N throwaway queries
  • run_workload()     – run a workload N times, return percentile stats
  • run_concurrent()   – fire concurrent clients and measure throughput
  • BenchmarkResult    – structured dataclass for one workload result
"""

from __future__ import annotations

import time
import statistics
import concurrent.futures
from dataclasses import dataclass, field, asdict
from typing import Callable, Any

import numpy as np


# ──────────────────────────────────────────────────────────────────────────────
# Data Structures
# ──────────────────────────────────────────────────────────────────────────────

@dataclass
class WorkloadResult:
    """Result for a single (platform, workload) pair."""
    platform:    str
    workload:    str          # e.g. "1-hop traversal"
    category:    str          # e.g. "traversals"
    iterations:  int
    p50_ms:      float
    p95_ms:      float
    mean_ms:     float
    min_ms:      float
    max_ms:      float
    latencies_ms: list[float] = field(repr=False, default_factory=list)
    notes:       str = ""

    def to_dict(self) -> dict:
        d = asdict(self)
        d.pop("latencies_ms")   # omit raw latencies from compact dict
        return d


@dataclass
class ConcurrencyResult:
    """Result for a concurrent mixed-workload sweep."""
    platform:     str
    concurrency:  int          # number of parallel clients
    read_ratio:   float        # e.g. 0.9 = 90 % reads
    duration_s:   float        # wall-clock duration of the sweep
    total_queries: int
    qps:          float        # queries per second
    error_count:  int
    notes:        str = ""

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass
class IngestResult:
    """Result for data-loading phase."""
    platform:          str
    node_count:        int
    relationship_count: int
    wall_clock_s:      float
    nodes_per_second:  float
    rels_per_second:   float
    method:            str      # e.g. "driver batching (batch_size=500)"
    notes:             str = ""

    def to_dict(self) -> dict:
        return asdict(self)


# ──────────────────────────────────────────────────────────────────────────────
# Core timing helpers
# ──────────────────────────────────────────────────────────────────────────────

def timed_query(fn: Callable[[], Any]) -> float:
    """
    Execute `fn` once and return the wall-clock latency in milliseconds.
    `fn` must encapsulate a single database round-trip (including result
    consumption, not just dispatch).
    """
    t0 = time.perf_counter()
    fn()
    t1 = time.perf_counter()
    return (t1 - t0) * 1000.0


def warm_up(fn: Callable[[], Any], n: int = 20) -> None:
    """Run `fn` `n` times to warm up caches; results are discarded."""
    for _ in range(n):
        try:
            fn()
        except Exception:
            pass


# ──────────────────────────────────────────────────────────────────────────────
# Workload runners
# ──────────────────────────────────────────────────────────────────────────────

def run_workload(
    platform: str,
    workload: str,
    category: str,
    fn: Callable[[], Any],
    *,
    warmup_n: int = 20,
    bench_n: int = 100,
    notes: str = "",
) -> WorkloadResult:
    """
    Measure the latency of `fn` over `bench_n` iterations after `warmup_n`
    warm-up calls.  Returns a WorkloadResult with p50 / p95 / mean / min / max.

    Parameters
    ----------
    fn : callable
        Zero-argument callable that executes one query and consumes results.
    warmup_n : int
        Number of warm-up iterations (results discarded).
    bench_n : int
        Number of measured iterations.
    """
    warm_up(fn, warmup_n)

    latencies: list[float] = []
    for _ in range(bench_n):
        try:
            ms = timed_query(fn)
            latencies.append(ms)
        except Exception as exc:
            notes += f" [ERROR: {exc}]"

    if not latencies:
        return WorkloadResult(
            platform=platform, workload=workload, category=category,
            iterations=0, p50_ms=float("nan"), p95_ms=float("nan"),
            mean_ms=float("nan"), min_ms=float("nan"), max_ms=float("nan"),
            latencies_ms=[], notes=notes or "All iterations failed",
        )

    arr = np.array(latencies)
    return WorkloadResult(
        platform=platform,
        workload=workload,
        category=category,
        iterations=len(latencies),
        p50_ms=float(np.percentile(arr, 50)),
        p95_ms=float(np.percentile(arr, 95)),
        mean_ms=float(arr.mean()),
        min_ms=float(arr.min()),
        max_ms=float(arr.max()),
        latencies_ms=latencies,
        notes=notes,
    )


def run_concurrent(
    platform: str,
    read_fn: Callable[[], Any],
    write_fn: Callable[[], Any],
    *,
    concurrency: int = 10,
    duration_s: float = 30.0,
    read_ratio: float = 0.9,
    notes: str = "",
) -> ConcurrencyResult:
    """
    Fire `concurrency` threads for `duration_s` seconds, mixing reads and writes
    at `read_ratio` (e.g. 0.9 = 90 % reads, 10 % writes).

    Returns queries-per-second and error count.
    """
    import threading
    import random

    counter_lock = threading.Lock()
    total_ok  = [0]
    total_err = [0]
    stop_flag = [False]

    def worker():
        while not stop_flag[0]:
            fn = read_fn if random.random() < read_ratio else write_fn
            try:
                fn()
                with counter_lock:
                    total_ok[0] += 1
            except Exception:
                with counter_lock:
                    total_err[0] += 1

    threads = [threading.Thread(target=worker, daemon=True) for _ in range(concurrency)]
    t0 = time.perf_counter()
    for t in threads:
        t.start()
    time.sleep(duration_s)
    stop_flag[0] = True
    for t in threads:
        t.join(timeout=5)
    elapsed = time.perf_counter() - t0

    total = total_ok[0] + total_err[0]
    qps   = total_ok[0] / elapsed if elapsed > 0 else 0.0

    return ConcurrencyResult(
        platform=platform,
        concurrency=concurrency,
        read_ratio=read_ratio,
        duration_s=elapsed,
        total_queries=total,
        qps=qps,
        error_count=total_err[0],
        notes=notes,
    )
