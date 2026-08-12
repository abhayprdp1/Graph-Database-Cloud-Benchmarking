"""
bench_arangodb.py
─────────────────
Benchmark runner for ArangoDB (ArangoGraph Cloud free trial).

Uses AQL queries over the HTTP API.
Writes results to: results/raw/arangodb.json

Environment variables:
  ARANGO_URL, ARANGO_USER, ARANGO_PASSWORD, ARANGO_DATABASE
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

import requests
from dotenv import load_dotenv
from rich.console import Console

load_dotenv()

import sys
sys.path.insert(0, str(Path(__file__).parent.parent))
from harness.runner import run_workload, run_concurrent
from workloads.queries import AQL

console = Console()
logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)s  %(message)s")

DATA_DIR    = Path(__file__).parent.parent / "data" / "pokec_sample"
RESULTS_DIR = Path(__file__).parent.parent / "results" / "raw"
PLATFORM    = "ArangoDB"

WARMUP_N      = int(os.getenv("WARMUP_ITERATIONS", 20))
BENCH_N       = int(os.getenv("BENCH_ITERATIONS",  100))
CONC_LEVELS   = [int(x) for x in os.getenv("CONCURRENCY_LEVELS", "1,10,40").split(",")]
CONC_DURATION = 30.0


class ArangoSession:
    def __init__(self):
        self.base = os.environ["ARANGO_URL"].rstrip("/")
        self.db   = os.environ.get("ARANGO_DATABASE", "benchmark")
        self.auth = (
            os.environ.get("ARANGO_USER", "root"),
            os.environ["ARANGO_PASSWORD"],
        )
        self.s = requests.Session()
        self.s.auth = self.auth
        self.s.headers["Content-Type"] = "application/json"

    def run_aql(self, query: str, bind_vars: dict = None) -> list:
        """Execute an AQL query and fully consume results."""
        payload = {"query": query}
        if bind_vars:
            payload["bindVars"] = bind_vars
        resp = self.s.post(
            f"{self.base}/_db/{self.db}/_api/cursor",
            json=payload,
        )
        resp.raise_for_status()
        data = resp.json()
        result = data.get("result", [])
        # Paginate if needed
        while data.get("hasMore"):
            cursor_id = data["id"]
            resp2 = self.s.put(f"{self.base}/_db/{self.db}/_api/cursor/{cursor_id}")
            resp2.raise_for_status()
            data = resp2.json()
            result.extend(data.get("result", []))
        return result


def sample_node_keys(n: int = 200) -> list[str]:
    with open(DATA_DIR / "nodes.csv", newline="", encoding="utf-8") as f:
        keys = [r["id"] for r in csv.DictReader(f)]
    random.shuffle(keys)
    return keys[:n]


def run_all(arango: ArangoSession) -> dict:
    node_keys = sample_node_keys(200)
    idx = [0]

    def next_key() -> str:
        v = node_keys[idx[0] % len(node_keys)]
        idx[0] += 1
        return v

    results = {
        "platform": PLATFORM,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "specs": {
            "vcpu":    "0.5 (free trial OnDemand)",
            "ram":     "4 GB (smallest ArangoGraph tier; free trial)",
            "storage": "10 GB",
            "tier":    "ArangoGraph Cloud free trial",
            "notes":   (
                "ArangoGraph free trial provides 4 GB RAM minimum -- larger than "
                "CognoDB free tier. Documented as a methodology caveat. "
                "No smaller free tier exists on ArangoGraph Cloud."
            ),
        },
        "workloads": [],
        "concurrency": [],
        "ingest": {},
    }

    for hop_name, aql_key in [
        ("1-hop traversal", "1-hop traversal"),
        ("2-hop traversal", "2-hop traversal"),
        ("3-hop traversal", "3-hop traversal"),
    ]:
        aql = AQL[aql_key]
        def fn(q=aql):
            key = next_key()
            start_id = f"users/{key}"
            arango.run_aql(q, {"start_id": start_id})
        wr = run_workload(PLATFORM, hop_name, "traversals", fn,
                          warmup_n=WARMUP_N, bench_n=BENCH_N)
        results["workloads"].append(wr.to_dict())
        console.print(f"  [green]{hop_name}[/]  p50={wr.p50_ms:.1f}ms  p95={wr.p95_ms:.1f}ms")

    def point_fn():
        arango.run_aql(AQL["point lookup"], {"id": next_key()})
    wr = run_workload(PLATFORM, "point lookup", "lookups", point_fn,
                      warmup_n=WARMUP_N, bench_n=BENCH_N,
                      notes="Index: _key (primary key) on users collection")
    results["workloads"].append(wr.to_dict())
    console.print(f"  [green]point lookup[/]  p50={wr.p50_ms:.1f}ms  p95={wr.p95_ms:.1f}ms")

    def filtered_fn():
        arango.run_aql(AQL["filtered lookup"], {"age": random.randint(18, 50)})
    wr = run_workload(PLATFORM, "filtered lookup", "lookups", filtered_fn,
                      warmup_n=WARMUP_N, bench_n=BENCH_N,
                      notes="Index: persistent on users.age")
    results["workloads"].append(wr.to_dict())
    console.print(f"  [green]filtered lookup[/]  p50={wr.p50_ms:.1f}ms  p95={wr.p95_ms:.1f}ms")

    def agg_fn():
        arango.run_aql(AQL["aggregation"])
    wr = run_workload(PLATFORM, "aggregation", "aggregations", agg_fn,
                      warmup_n=WARMUP_N, bench_n=BENCH_N)
    results["workloads"].append(wr.to_dict())
    console.print(f"  [green]aggregation[/]  p50={wr.p50_ms:.1f}ms  p95={wr.p95_ms:.1f}ms")

    # Concurrency sweep
    for conc in CONC_LEVELS:
        def read_fn():
            a = ArangoSession()
            a.run_aql(AQL["mixed read"], {"start_id": f"users/{next_key()}"})
        def write_fn():
            a = ArangoSession()
            ts = datetime.now(timezone.utc).isoformat()
            a.run_aql(AQL["mixed write"], {"id": next_key(), "ts": ts})
        cr = run_concurrent(PLATFORM, read_fn, write_fn,
                             concurrency=conc, duration_s=CONC_DURATION,
                             read_ratio=0.9)
        results["concurrency"].append(cr.to_dict())
        console.print(f"  concurrency={conc}  QPS={cr.qps:.1f}  errors={cr.error_count}")

    return results


def main():
    console.rule(f"[bold blue]{PLATFORM}")
    ingest_path = RESULTS_DIR / "ingest_arangodb.json"
    ingest = json.loads(ingest_path.read_text()) if ingest_path.exists() else {
        "method": "HTTP bulk insert /_api/document (batch_size=500)",
        "notes": "Run loaders/load_arangodb.py first",
    }
    arango = ArangoSession()
    results = run_all(arango)
    results["ingest"] = ingest

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out = RESULTS_DIR / "arangodb.json"
    out.write_text(json.dumps(results, indent=2), encoding="utf-8")
    console.print(f"[bold green][OK] {out}[/bold green]")


if __name__ == "__main__":
    main()
