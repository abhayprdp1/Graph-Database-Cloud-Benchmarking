"""
bench_cognodb.py
────────────────
Benchmark runner for CognoDB Cloud.

Measures all required metrics and writes results to:
  results/raw/cognodb.json

Usage:
  python workloads/bench_cognodb.py

Environment variables:
  COGNODB_URI, COGNODB_USER, COGNODB_PASSWORD
  WARMUP_ITERATIONS  (default 20)
  BENCH_ITERATIONS   (default 100)
  CONCURRENCY_LEVELS (default 1,10,40)
"""

from __future__ import annotations

import os
import csv
import json
import random
import time
import logging
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from neo4j import GraphDatabase
from rich.console import Console
from rich.table import Table

load_dotenv()

import sys
sys.path.insert(0, str(Path(__file__).parent.parent))
from harness.runner import run_workload, run_concurrent, IngestResult
from workloads.queries import CYPHER

console = Console()
log = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)s  %(message)s")

DATA_DIR    = Path(__file__).parent.parent / "data" / "pokec_sample"
RESULTS_DIR = Path(__file__).parent.parent / "results" / "raw"
PLATFORM    = "CognoDB"

WARMUP_N     = int(os.getenv("WARMUP_ITERATIONS", 20))
BENCH_N      = int(os.getenv("BENCH_ITERATIONS",  100))
CONC_LEVELS  = [int(x) for x in os.getenv("CONCURRENCY_LEVELS", "1,10,40").split(",")]
CONC_DURATION = 30.0   # seconds per concurrency level


def get_driver():
    uri  = os.environ["COGNODB_URI"]
    user = os.environ.get("COGNODB_USER", "cognodb")
    pwd  = os.environ["COGNODB_PASSWORD"]
    return GraphDatabase.driver(uri, auth=(user, pwd))


def sample_node_ids(n: int = 200) -> list[int]:
    """Read a random sample of node IDs from the local CSV."""
    path = DATA_DIR / "nodes.csv"
    with open(path, newline="", encoding="utf-8") as f:
        ids = [int(r["id"]) for r in csv.DictReader(f)]
    random.shuffle(ids)
    return ids[:n]


def run_all(driver) -> dict:
    node_ids = sample_node_ids(200)
    idx = [0]

    def next_id():
        v = node_ids[idx[0] % len(node_ids)]
        idx[0] += 1
        return v

    results = {
        "platform": PLATFORM,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "specs": {
            "vcpu":    "0.5 (burstable)",
            "ram":     "256 MB",
            "storage": "1 GB",
            "tier":    "c0 free",
            "notes":   "CognoDB Cloud free tier; bolt+s:// connection",
        },
        "workloads": [],
        "concurrency": [],
        "ingest": {},
    }

    with driver.session() as session:
        console.rule(f"[bold blue]{PLATFORM} -- Traversals")

        # ── Traversal workloads ────────────────────────────────────────────
        for hop_name, cypher in [
            ("1-hop traversal", CYPHER["1-hop traversal"]),
            ("2-hop traversal", CYPHER["2-hop traversal"]),
            ("3-hop traversal", CYPHER["3-hop traversal"]),
        ]:
            def fn(c=cypher):
                nid = next_id()
                session.run(c, id=nid).consume()

            wr = run_workload(PLATFORM, hop_name, "traversals", fn,
                              warmup_n=WARMUP_N, bench_n=BENCH_N)
            results["workloads"].append(wr.to_dict())
            console.print(f"  [green]{hop_name}[/]  p50={wr.p50_ms:.1f}ms  p95={wr.p95_ms:.1f}ms")

        console.rule(f"[bold blue]{PLATFORM} -- Lookups")

        # ── Lookup workloads ───────────────────────────────────────────────
        def point_fn():
            session.run(CYPHER["point lookup"], id=next_id()).consume()

        wr = run_workload(PLATFORM, "point lookup", "lookups", point_fn,
                          warmup_n=WARMUP_N, bench_n=BENCH_N,
                          notes="Index: UNIQUE constraint on User.id")
        results["workloads"].append(wr.to_dict())
        console.print(f"  [green]point lookup[/]  p50={wr.p50_ms:.1f}ms  p95={wr.p95_ms:.1f}ms")

        def filtered_fn():
            session.run(CYPHER["filtered lookup"], age=random.randint(18, 50)).consume()

        wr = run_workload(PLATFORM, "filtered lookup", "lookups", filtered_fn,
                          warmup_n=WARMUP_N, bench_n=BENCH_N,
                          notes="Index: persistent index on User.age")
        results["workloads"].append(wr.to_dict())
        console.print(f"  [green]filtered lookup[/]  p50={wr.p50_ms:.1f}ms  p95={wr.p95_ms:.1f}ms")

        console.rule(f"[bold blue]{PLATFORM} -- Aggregation")

        def agg_fn():
            session.run(CYPHER["aggregation"]).consume()

        wr = run_workload(PLATFORM, "aggregation", "aggregations", agg_fn,
                          warmup_n=WARMUP_N, bench_n=BENCH_N)
        results["workloads"].append(wr.to_dict())
        console.print(f"  [green]aggregation[/]  p50={wr.p50_ms:.1f}ms  p95={wr.p95_ms:.1f}ms")

        console.rule(f"[bold blue]{PLATFORM} -- Concurrency Sweep")

        # ── Concurrency sweep ──────────────────────────────────────────────
        # We need per-thread sessions, so close the current one
    driver.close()

    driver2 = get_driver()
    for conc in CONC_LEVELS:
        def read_fn(d=driver2):
            with d.session() as s:
                s.run(CYPHER["mixed read"], id=next_id()).consume()

        def write_fn(d=driver2):
            with d.session() as s:
                ts = datetime.now(timezone.utc).isoformat()
                s.run(CYPHER["mixed write"], id=next_id(), ts=ts).consume()

        cr = run_concurrent(
            PLATFORM, read_fn, write_fn,
            concurrency=conc,
            duration_s=CONC_DURATION,
            read_ratio=0.9,
            notes="90% reads / 10% writes; per-thread sessions",
        )
        results["concurrency"].append(cr.to_dict())
        console.print(f"  concurrency={conc}  QPS={cr.qps:.1f}  errors={cr.error_count}")

    driver2.close()
    return results


def main():
    console.print(f"\n[bold cyan]Benchmarking {PLATFORM}[/bold cyan]\n")

    # ── Measure ingest time by reading loader log (or re-running load) ────
    # We load ingest stats from a side-car file written by the loader.
    ingest_stats_path = RESULTS_DIR / "ingest_cognodb.json"
    if ingest_stats_path.exists():
        with open(ingest_stats_path) as f:
            ingest = json.load(f)
    else:
        ingest = {
            "method": "driver batching (batch_size=500, MERGE/UNWIND)",
            "node_count": 0,
            "relationship_count": 0,
            "wall_clock_s": None,
            "nodes_per_second": None,
            "rels_per_second": None,
            "notes": "Run loaders/load_cognodb.py first to capture ingest stats",
        }
    
    driver = get_driver()
    results = run_all(driver)
    results["ingest"] = ingest

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out = RESULTS_DIR / "cognodb.json"
    with open(out, "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2)

    console.print(f"\n[bold green][OK] Results written to {out}[/bold green]")


if __name__ == "__main__":
    main()
