"""
load_memgraph.py
────────────────
Loads the Pokec benchmark dataset into Memgraph (self-hosted via Docker).

Memgraph is Bolt-compatible and understands Cypher, so we reuse the
Neo4j Python driver -- same logic as load_cognodb.py / load_neo4j.py.

Docker setup (run before this script):
  docker run -it -p 7687:7687 -m 256m --cpus="0.5" \\
    memgraph/memgraph-platform

Resource limits match CognoDB free tier: 0.5 vCPU, 256 MB RAM.

Usage:
  python loaders/load_memgraph.py [--batch-size 500] [--clear]

Environment variables:
  MEMGRAPH_URI       bolt://localhost:7687
  MEMGRAPH_USER      (empty for default Memgraph)
  MEMGRAPH_PASSWORD  (empty for default Memgraph)
"""

from __future__ import annotations

import os
import csv
import time
import logging
import argparse
from pathlib import Path

from dotenv import load_dotenv
from neo4j import GraphDatabase
from tqdm import tqdm

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)s  %(message)s")
log = logging.getLogger(__name__)

DATA_DIR = Path(__file__).parent.parent / "data" / "pokec_sample"


def get_driver():
    uri  = os.environ.get("MEMGRAPH_URI", "bolt://localhost:7687")
    user = os.environ.get("MEMGRAPH_USER", "")
    pwd  = os.environ.get("MEMGRAPH_PASSWORD", "")
    log.info("Connecting to Memgraph at %s", uri)
    auth = (user, pwd) if user else ("", "")
    return GraphDatabase.driver(uri, auth=auth, encrypted=False)


def clear_database(session) -> None:
    log.info("Clearing existing data …")
    session.run("MATCH (n) DETACH DELETE n")


def create_indexes(session) -> None:
    log.info("Creating indexes …")
    # Memgraph uses slightly different syntax for constraints
    try:
        session.run("CREATE CONSTRAINT ON (u:User) ASSERT u.id IS UNIQUE")
    except Exception:
        session.run("CREATE INDEX ON :User(id)")
    try:
        session.run("CREATE INDEX ON :User(age)")
    except Exception:
        log.warning("Age index may already exist; continuing.")
    log.info("Indexes ready.")


def load_nodes(session, batch_size: int) -> int:
    nodes_path = DATA_DIR / "nodes.csv"
    with open(nodes_path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))

    total = 0
    for i in tqdm(range(0, len(rows), batch_size), desc="Nodes"):
        batch = rows[i : i + batch_size]
        params = []
        for r in batch:
            try:
                age = int(r["age"]) if r["age"] else None
            except ValueError:
                age = None
            params.append({
                "id":     int(r["id"]),
                "gender": r["gender"] or None,
                "age":    age,
                "region": r["region"] or None,
            })
        session.run(
            "UNWIND $rows AS row "
            "MERGE (u:User {id: row.id}) "
            "SET u.gender = row.gender, u.age = row.age, u.region = row.region",
            rows=params,
        )
        total += len(batch)
    log.info("Loaded %d nodes", total)
    return total


def load_edges(session, batch_size: int) -> int:
    edges_path = DATA_DIR / "edges.csv"
    with open(edges_path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))

    total = 0
    for i in tqdm(range(0, len(rows), batch_size), desc="Edges"):
        batch = rows[i : i + batch_size]
        params = [{"src": int(r["src"]), "dst": int(r["dst"])} for r in batch]
        session.run(
            "UNWIND $rows AS row "
            "MATCH (a:User {id: row.src}), (b:User {id: row.dst}) "
            "MERGE (a)-[:KNOWS]->(b)",
            rows=params,
        )
        total += len(batch)
    log.info("Loaded %d edges", total)
    return total


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--clear", action="store_true")
    args = parser.parse_args()

    driver = get_driver()
    t0 = time.perf_counter()

    with driver.session() as session:
        if args.clear:
            clear_database(session)
        create_indexes(session)
        node_count = load_nodes(session, args.batch_size)
        rel_count  = load_edges(session, args.batch_size)

    wall_s = time.perf_counter() - t0
    driver.close()

    log.info("─" * 50)
    log.info("Memgraph load complete")
    log.info("  Nodes:         %d  (%.0f/s)", node_count, node_count / wall_s)
    log.info("  Relationships: %d  (%.0f/s)", rel_count,  rel_count  / wall_s)
    log.info("  Wall time:     %.1f s", wall_s)
    log.info("─" * 50)


if __name__ == "__main__":
    main()
