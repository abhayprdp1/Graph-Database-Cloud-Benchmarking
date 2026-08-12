"""
bench_tigergraph.py
───────────────────
Benchmark runner for TigerGraph Cloud (free tier).

Calls pre-installed GSQL queries via the RESTPP HTTP API.
Writes results to: results/raw/tigergraph.json

Environment variables:
  TIGERGRAPH_HOST, TIGERGRAPH_GRAPH, TIGERGRAPH_USERNAME,
  TIGERGRAPH_PASSWORD, TIGERGRAPH_SECRET
"""

from __future__ import annotations

import os
import csv
import json
import random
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
from workloads.queries import GSQL_QUERIES

console = Console()
logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)s  %(message)s")

DATA_DIR    = Path(__file__).parent.parent / "data" / "pokec_sample"
RESULTS_DIR = Path(__file__).parent.parent / "results" / "raw"
PLATFORM    = "TigerGraph"

WARMUP_N      = int(os.getenv("WARMUP_ITERATIONS", 20))
BENCH_N       = int(os.getenv("BENCH_ITERATIONS",  100))
CONC_LEVELS   = [int(x) for x in os.getenv("CONCURRENCY_LEVELS", "1,10,40").split(",")]
CONC_DURATION = 30.0


class TigerClient:
    def __init__(self):
        self.host  = os.environ["TIGERGRAPH_HOST"].rstrip("/")
        self.graph = os.environ.get("TIGERGRAPH_GRAPH", "BenchmarkGraph")
        self.token = self._get_token()
        self.s = requests.Session()
        self.s.headers["Authorization"] = f"Bearer {self.token}"

    def _get_token(self) -> str:
        secret = os.environ.get("TIGERGRAPH_SECRET", "")
        resp = requests.post(
            f"{self.host}/requesttoken",
            json={"secret": secret, "lifetime": 86400},
        )
        resp.raise_for_status()
        return resp.json()["token"]

    def query(self, name: str, params: dict) -> dict:
        resp = self.s.get(
            f"{self.host}/query/{self.graph}/{name}",
            params=params,
        )
        resp.raise_for_status()
        return resp.json()


def sample_node_ids(n: int = 200) -> list[int]:
    with open(DATA_DIR / "nodes.csv", newline="", encoding="utf-8") as f:
        ids = [int(r["id"]) for r in csv.DictReader(f)]
    random.shuffle(ids)
    return ids[:n]


def run_all(tg: TigerClient) -> dict:
    node_ids = sample_node_ids(200)
    idx = [0]

    def next_id() -> int:
        v = node_ids[idx[0] % len(node_ids)]
        idx[0] += 1
        return v

    results = {
        "platform": PLATFORM,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "specs": {
            "vcpu":    "0.5 (TG Cloud free tier TG.Free)",
            "ram":     "4 GB",
            "storage": "50 GB",
            "tier":    "TigerGraph Cloud TG.Free",
            "notes":   (
                "TigerGraph TG.Free provides 4 GB RAM minimum. "
                "Documented as methodology caveat -- no smaller free tier available."
            ),
        },
        "workloads": [],
        "concurrency": [],
        "ingest": {},
    }

    for hop_name in ["1-hop traversal", "2-hop traversal", "3-hop traversal"]:
        q = GSQL_QUERIES[hop_name]
        def fn(qq=q):
            tg.query(qq["name"], qq["params"](next_id()))
        wr = run_workload(PLATFORM, hop_name, "traversals", fn,
                          warmup_n=WARMUP_N, bench_n=BENCH_N)
        results["workloads"].append(wr.to_dict())
        console.print(f"  [green]{hop_name}[/]  p50={wr.p50_ms:.1f}ms  p95={wr.p95_ms:.1f}ms")

    def point_fn():
        tg.query("point_lookup", {"p": next_id()})
    wr = run_workload(PLATFORM, "point lookup", "lookups", point_fn,
                      warmup_n=WARMUP_N, bench_n=BENCH_N,
                      notes="Index: primary ID on User vertex")
    results["workloads"].append(wr.to_dict())
    console.print(f"  [green]point lookup[/]  p50={wr.p50_ms:.1f}ms  p95={wr.p95_ms:.1f}ms")

    def filtered_fn():
        tg.query("filtered_lookup", {"min_age": random.randint(18, 50)})
    wr = run_workload(PLATFORM, "filtered lookup", "lookups", filtered_fn,
                      warmup_n=WARMUP_N, bench_n=BENCH_N,
                      notes="Index: attribute index on User.age")
    results["workloads"].append(wr.to_dict())
    console.print(f"  [green]filtered lookup[/]  p50={wr.p50_ms:.1f}ms  p95={wr.p95_ms:.1f}ms")

    def agg_fn():
        tg.query("top_degree", {})
    wr = run_workload(PLATFORM, "aggregation", "aggregations", agg_fn,
                      warmup_n=WARMUP_N, bench_n=BENCH_N)
    results["workloads"].append(wr.to_dict())
    console.print(f"  [green]aggregation[/]  p50={wr.p50_ms:.1f}ms  p95={wr.p95_ms:.1f}ms")

    for conc in CONC_LEVELS:
        def read_fn():
            t = TigerClient()
            q = GSQL_QUERIES["mixed read"]
            t.query(q["name"], q["params"](next_id()))
        def write_fn():
            t = TigerClient()
            ts = datetime.now(timezone.utc).isoformat()
            t.query("update_user", {"p": next_id(), "ts": ts})
        cr = run_concurrent(PLATFORM, read_fn, write_fn,
                             concurrency=conc, duration_s=CONC_DURATION,
                             read_ratio=0.9)
        results["concurrency"].append(cr.to_dict())
        console.print(f"  concurrency={conc}  QPS={cr.qps:.1f}  errors={cr.error_count}")

    return results


def main():
    console.rule(f"[bold blue]{PLATFORM}")
    ingest_path = RESULTS_DIR / "ingest_tigergraph.json"
    ingest = json.loads(ingest_path.read_text()) if ingest_path.exists() else {
        "method": "RESTPP loading job via CSV upload (batch_size=1000)",
        "notes": "Run loaders/load_tigergraph.py first",
    }
    tg = TigerClient()
    results = run_all(tg)
    results["ingest"] = ingest

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out = RESULTS_DIR / "tigergraph.json"
    out.write_text(json.dumps(results, indent=2), encoding="utf-8")
    console.print(f"[bold green][OK] {out}[/bold green]")


if __name__ == "__main__":
    main()
