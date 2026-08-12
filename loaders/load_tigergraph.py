"""
load_tigergraph.py
──────────────────
Loads the Pokec benchmark dataset into TigerGraph Cloud (free tier).

Steps performed:
  1. Install schema (vertex type User, edge type KNOWS)
  2. Install benchmark GSQL queries
  3. Bulk-load nodes then edges via the RESTPP /ddl endpoint (CSV upload)

Uses pyTigerGraph for authentication / token management, then falls back
to direct HTTP for bulk loading.

Usage:
  python loaders/load_tigergraph.py [--batch-size 1000] [--clear]

Environment variables:
  TIGERGRAPH_HOST      https://<subdomain>.i.tgcloud.io
  TIGERGRAPH_GRAPH     BenchmarkGraph
  TIGERGRAPH_USERNAME  tigergraph
  TIGERGRAPH_PASSWORD  <password>
  TIGERGRAPH_SECRET    <secret>  (create in TG Admin Portal)
"""

from __future__ import annotations

import os
import csv
import json
import time
import logging
import argparse
from pathlib import Path

import requests
from dotenv import load_dotenv
from tqdm import tqdm

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)s  %(message)s")
log = logging.getLogger(__name__)

DATA_DIR = Path(__file__).parent.parent / "data" / "pokec_sample"

SCHEMA_GSQL = """
USE GLOBAL
DROP ALL

CREATE VERTEX User (PRIMARY_ID id INT, gender STRING, age INT, region STRING, last_seen STRING)
  WITH primary_id_as_attribute="true"

CREATE UNDIRECTED EDGE KNOWS (FROM User, TO User)

CREATE GRAPH BenchmarkGraph (User, KNOWS)
"""

LOAD_JOB_NODES = """
USE GRAPH BenchmarkGraph
CREATE LOADING JOB load_users FOR GRAPH BenchmarkGraph {
  DEFINE FILENAME f;
  LOAD f TO VERTEX User
    VALUES ($0, $1, $2, $3)
    USING SEPARATOR=",", HEADER="true";
}
"""

LOAD_JOB_EDGES = """
USE GRAPH BenchmarkGraph
CREATE LOADING JOB load_knows FOR GRAPH BenchmarkGraph {
  DEFINE FILENAME f;
  LOAD f TO EDGE KNOWS
    VALUES ($0, $1)
    USING SEPARATOR=",", HEADER="true";
}
"""


class TigerGraphClient:
    """Minimal TigerGraph REST client (avoids pyTigerGraph version conflicts)."""

    def __init__(self):
        self.host   = os.environ["TIGERGRAPH_HOST"].rstrip("/")
        self.graph  = os.environ.get("TIGERGRAPH_GRAPH", "BenchmarkGraph")
        self.user   = os.environ.get("TIGERGRAPH_USERNAME", "tigergraph")
        self.pwd    = os.environ["TIGERGRAPH_PASSWORD"]
        self.secret = os.environ.get("TIGERGRAPH_SECRET", "")
        self.token  = self._get_token()
        self.sess   = requests.Session()
        self.sess.headers["Authorization"] = f"Bearer {self.token}"

    def _get_token(self) -> str:
        resp = requests.post(
            f"{self.host}/requesttoken",
            json={"secret": self.secret, "lifetime": 86400},
        )
        resp.raise_for_status()
        return resp.json()["token"]

    def gsql(self, query: str) -> dict:
        """Run a GSQL statement."""
        resp = self.sess.post(
            f"{self.host}/gsqlserver/gsql/file",
            data=query.encode(),
        )
        resp.raise_for_status()
        return resp.json() if resp.content else {}

    def run_loading_job(self, job_name: str, filename: str, data: str) -> dict:
        """POST data to a loading job."""
        resp = self.sess.post(
            f"{self.host}/ddl/{self.graph}?tag={job_name}&filename=f",
            data=data.encode("utf-8"),
            headers={"Content-Type": "text/plain"},
        )
        resp.raise_for_status()
        return resp.json()

    def query(self, qname: str, params: dict) -> dict:
        resp = self.sess.get(
            f"{self.host}/query/{self.graph}/{qname}",
            params=params,
        )
        resp.raise_for_status()
        return resp.json()


def install_schema(client: TigerGraphClient, clear: bool) -> None:
    log.info("Installing schema …")
    client.gsql(SCHEMA_GSQL if clear else f"USE GRAPH {client.graph}")
    log.info("Schema installed.")


def install_queries(client: TigerGraphClient) -> None:
    """Install and compile GSQL benchmark queries."""
    from workloads.queries import GSQL_SOURCE
    import sys, os
    sys.path.insert(0, str(Path(__file__).parent.parent))

    log.info("Installing GSQL queries …")
    for name, src in GSQL_SOURCE.items():
        try:
            client.gsql(f"USE GRAPH {client.graph}\n{src}")
            client.gsql(f"USE GRAPH {client.graph}\nINSTALL QUERY {name}")
            log.info("  [OK] %s", name)
        except Exception as exc:
            log.warning("  [FAIL] %s: %s", name, exc)


def build_csv_string(rows: list[dict], fields: list[str]) -> str:
    """Build a CSV string for TigerGraph loading job."""
    lines = [",".join(fields)]
    for r in rows:
        lines.append(",".join(str(r.get(f, "")) for f in fields))
    return "\n".join(lines)


def load_nodes(client: TigerGraphClient, batch_size: int) -> int:
    nodes_path = DATA_DIR / "nodes.csv"
    with open(nodes_path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))

    # Install loading job
    client.gsql(f"USE GRAPH {client.graph}\n" + LOAD_JOB_NODES)

    total = 0
    for i in tqdm(range(0, len(rows), batch_size), desc="Nodes"):
        batch = rows[i : i + batch_size]
        csv_data = "id,gender,age,region\n"
        for r in batch:
            age = r.get("age") or ""
            csv_data += f"{r['id']},{r.get('gender','')},{age},{r.get('region','')}\n"
        client.run_loading_job("load_users", "f", csv_data)
        total += len(batch)
    log.info("Loaded %d nodes", total)
    return total


def load_edges(client: TigerGraphClient, batch_size: int) -> int:
    edges_path = DATA_DIR / "edges.csv"
    with open(edges_path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))

    # Install edge loading job
    client.gsql(f"USE GRAPH {client.graph}\n" + LOAD_JOB_EDGES)

    total = 0
    for i in tqdm(range(0, len(rows), batch_size), desc="Edges"):
        batch = rows[i : i + batch_size]
        csv_data = "src,dst\n" + "\n".join(f"{r['src']},{r['dst']}" for r in batch)
        client.run_loading_job("load_knows", "f", csv_data)
        total += len(batch)
    log.info("Loaded %d edges", total)
    return total


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-size", type=int, default=1000)
    parser.add_argument("--clear", action="store_true",
                        help="Re-install schema (drops all data!)")
    args = parser.parse_args()

    client = TigerGraphClient()

    t0 = time.perf_counter()
    install_schema(client, args.clear)
    install_queries(client)
    node_count = load_nodes(client, args.batch_size)
    rel_count  = load_edges(client, args.batch_size)
    wall_s = time.perf_counter() - t0

    log.info("─" * 50)
    log.info("TigerGraph load complete")
    log.info("  Nodes:         %d  (%.0f/s)", node_count, node_count / wall_s)
    log.info("  Relationships: %d  (%.0f/s)", rel_count,  rel_count  / wall_s)
    log.info("  Wall time:     %.1f s", wall_s)
    log.info("─" * 50)


if __name__ == "__main__":
    main()
