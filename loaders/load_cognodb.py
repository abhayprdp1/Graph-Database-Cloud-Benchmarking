"""
load_cognodb.py
───────────────
Loads the Pokec benchmark dataset into CognoDB Cloud.

CognoDB is fully Neo4j Bolt/Cypher compatible, so we use the official
Neo4j Python driver pointed at the bolt+s:// URI.

Usage:
  python loaders/load_cognodb.py [--batch-size 500] [--clear]

Environment variables (set in .env):
  COGNODB_URI       bolt+s://<instance-id>.databases.cognodb.cloud
  COGNODB_USER      cognodb
  COGNODB_PASSWORD  <generated password>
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
    uri  = os.environ["COGNODB_URI"]
    user = os.environ.get("COGNODB_USER", "cognodb")
    pwd  = os.environ["COGNODB_PASSWORD"]
    log.info("Connecting to CognoDB at %s", uri)
    return GraphDatabase.driver(uri, auth=(user, pwd))


def clear_database(session) -> None:
    log.info("Clearing existing data …")
    session.run("MATCH (n) DETACH DELETE n")


def create_indexes(session) -> None:
    log.info("Creating indexes …")
    # Unique constraint on User.id (also creates an index)
    session.run("CREATE CONSTRAINT user_id IF NOT EXISTS FOR (u:User) REQUIRE u.id IS UNIQUE")
    # Composite index on age for filtered lookups
    session.run("CREATE INDEX user_age IF NOT EXISTS FOR (u:User) ON (u.age)")
    log.info("Indexes ready.")


def load_nodes(session, batch_size: int) -> int:
    nodes_path = DATA_DIR / "nodes.csv"
    log.info("Loading nodes from %s …", nodes_path)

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
    log.info("Loading edges from %s …", edges_path)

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
    parser.add_argument("--clear", action="store_true", help="Delete all existing data first")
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
    log.info("CognoDB load complete")
    log.info("  Nodes:         %d  (%.0f/s)", node_count, node_count / wall_s)
    log.info("  Relationships: %d  (%.0f/s)", rel_count,  rel_count  / wall_s)
    log.info("  Wall time:     %.1f s", wall_s)
    log.info("─" * 50)


if __name__ == "__main__":
    main()
