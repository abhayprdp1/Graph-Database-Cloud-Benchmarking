"""
bench_memgraph.py
─────────────────
Benchmark runner for Memgraph (self-hosted via Docker).

Uses the Neo4j Python driver over Bolt (same as CognoDB).
Writes results to: results/raw/memgraph.json

Prerequisites:
  docker run -it -p 7687:7687 -m 256m --cpus="0.5" \\
    memgraph/memgraph-platform

Environment variables:
  MEMGRAPH_URI (default: bolt://localhost:7687)
  MEMGRAPH_USER, MEMGRAPH_PASSWORD
"""

from __future__ import annotations

import os
import csv
import json
import random
import logging
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from neo4j import GraphDatabase
from rich.console import Console

load_dotenv()

import sys
sys.path.insert(0, str(Path(__file__).parent.parent))
from harness.runner import run_workload, run_concurrent
from workloads.queries import CYPHER

console = Console()
logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)s  %(message)s")

DATA_DIR    = Path(__file__).parent.parent / "data" / "pokec_sample"
RESULTS_DIR = Path(__file__).parent.parent / "results" / "raw"
PLATFORM    = "Memgraph"

WARMUP_N      = int(os.getenv("WARMUP_ITERATIONS", 20))
BENCH_N       = int(os.getenv("BENCH_ITERATIONS",  100))
CONC_LEVELS   = [int(x) for x in os.getenv("CONCURRENCY_LEVELS", "1,10,40").split(",")]
CONC_DURATION = 30.0


def get_driver():
    uri  = os.environ.get("MEMGRAPH_URI", "bolt://localhost:7687")
    user = os.environ.get("MEMGRAPH_USER", "")
    pwd  = os.environ.get("MEMGRAPH_PASSWORD", "")
    auth = (user, pwd) if user else ("", "")
    return GraphDatabase.driver(uri, auth=auth, encrypted=False)


def sample_node_ids(n: int = 200) -> list[int]:
    with open(DATA_DIR / "nodes.csv", newline="", encoding="utf-8") as f:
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
            "vcpu":    "0.5",
            "ram":     "256 MB",
            "storage": "1 GB",
            "tier":    "Docker self-hosted (resource-capped)",
            "notes":   (
                "docker run -m 256m --cpus=0.5 memgraph/memgraph-platform. "
                "Resources deliberately capped to match CognoDB free tier."
            ),
        },
        "workloads": [],
        "concurrency": [],
        "ingest": {},
    }

    with driver.session() as session:
        for hop_name, cypher in [
            ("1-hop traversal", CYPHER["1-hop traversal"]),
            ("2-hop traversal", CYPHER["2-hop traversal"]),
            ("3-hop traversal", CYPHER["3-hop traversal"]),
        ]:
            def fn(c=cypher):
                session.run(c, id=next_id()).consume()
            wr = run_workload(PLATFORM, hop_name, "traversals", fn,
                              warmup_n=WARMUP_N, bench_n=BENCH_N)
            results["workloads"].append(wr.to_dict())
            console.print(f"  [green]{hop_name}[/]  p50={wr.p50_ms:.1f}ms  p95={wr.p95_ms:.1f}ms")

        def point_fn():
            session.run(CYPHER["point lookup"], id=next_id()).consume()
        wr = run_workload(PLATFORM, "point lookup", "lookups", point_fn,
                          warmup_n=WARMUP_N, bench_n=BENCH_N,
                          notes="Index: UNIQUE on User.id")
        results["workloads"].append(wr.to_dict())
        console.print(f"  [green]point lookup[/]  p50={wr.p50_ms:.1f}ms  p95={wr.p95_ms:.1f}ms")

        def filtered_fn():
            session.run(CYPHER["filtered lookup"], age=random.randint(18, 50)).consume()
        wr = run_workload(PLATFORM, "filtered lookup", "lookups", filtered_fn,
                          warmup_n=WARMUP_N, bench_n=BENCH_N,
                          notes="Index: on User.age")
        results["workloads"].append(wr.to_dict())
        console.print(f"  [green]filtered lookup[/]  p50={wr.p50_ms:.1f}ms  p95={wr.p95_ms:.1f}ms")

        def agg_fn():
            session.run(CYPHER["aggregation"]).consume()
        wr = run_workload(PLATFORM, "aggregation", "aggregations", agg_fn,
                          warmup_n=WARMUP_N, bench_n=BENCH_N)
        results["workloads"].append(wr.to_dict())
        console.print(f"  [green]aggregation[/]  p50={wr.p50_ms:.1f}ms  p95={wr.p95_ms:.1f}ms")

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
        cr = run_concurrent(PLATFORM, read_fn, write_fn,
                             concurrency=conc, duration_s=CONC_DURATION,
                             read_ratio=0.9)
        results["concurrency"].append(cr.to_dict())
        console.print(f"  concurrency={conc}  QPS={cr.qps:.1f}  errors={cr.error_count}")
    driver2.close()

    return results


def main():
    console.rule(f"[bold blue]{PLATFORM}")
    ingest_path = RESULTS_DIR / "ingest_memgraph.json"
    ingest = json.loads(ingest_path.read_text()) if ingest_path.exists() else {
        "method": "driver batching (batch_size=500, MERGE/UNWIND)",
        "notes": "Run loaders/load_memgraph.py first",
    }
    driver = get_driver()
    results = run_all(driver)
    results["ingest"] = ingest

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out = RESULTS_DIR / "memgraph.json"
    out.write_text(json.dumps(results, indent=2), encoding="utf-8")
    console.print(f"[bold green][OK] {out}[/bold green]")


if __name__ == "__main__":
    main()
