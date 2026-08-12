"""
load_arangodb.py
────────────────
Loads the Pokec benchmark dataset into ArangoDB (ArangoGraph Cloud free trial).

Uses the ArangoDB HTTP API directly via `requests` to avoid driver version
issues, and batches documents using the `/_api/document` bulk endpoint.

Schema:
  collection: users      (documents with _key = str(id))
  edge coll:  knows      (from: "users/<src>", to: "users/<dst>")

Indexes created:
  - persistent index on users.age (for filtered lookups)

Usage:
  python loaders/load_arangodb.py [--batch-size 500] [--clear]

Environment variables:
  ARANGO_URL       https://<deployment>.arangodb.cloud:8529
  ARANGO_USER      root
  ARANGO_PASSWORD  <password>
  ARANGO_DATABASE  benchmark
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


class ArangoClient:
    def __init__(self):
        self.base  = os.environ["ARANGO_URL"].rstrip("/")
        self.db    = os.environ.get("ARANGO_DATABASE", "benchmark")
        self.auth  = (
            os.environ.get("ARANGO_USER", "root"),
            os.environ["ARANGO_PASSWORD"],
        )
        self.session = requests.Session()
        self.session.auth = self.auth
        self.session.headers.update({"Content-Type": "application/json"})

    def _db_url(self, path: str) -> str:
        return f"{self.base}/_db/{self.db}{path}"

    def create_database(self) -> None:
        """Create the benchmark database if it doesn't exist."""
        resp = self.session.post(
            f"{self.base}/_api/database",
            json={"name": self.db},
        )
        if resp.status_code not in (201, 409):
            resp.raise_for_status()
        log.info("Database '%s' ready.", self.db)

    def create_collection(self, name: str, is_edge: bool = False) -> None:
        resp = self.session.post(
            self._db_url("/_api/collection"),
            json={"name": name, "type": 3 if is_edge else 2},
        )
        if resp.status_code not in (200, 409):
            resp.raise_for_status()
        log.info("Collection '%s' ready (edge=%s).", name, is_edge)

    def clear_collection(self, name: str) -> None:
        self.session.put(self._db_url(f"/_api/collection/{name}/truncate"))

    def create_persistent_index(self, coll: str, fields: list[str]) -> None:
        resp = self.session.post(
            self._db_url(f"/_api/index?collection={coll}"),
            json={"type": "persistent", "fields": fields, "sparse": True},
        )
        if resp.status_code not in (200, 201):
            log.warning("Index creation returned %s", resp.status_code)
        else:
            log.info("Persistent index on %s.%s created.", coll, fields)

    def bulk_insert(self, coll: str, docs: list[dict]) -> None:
        resp = self.session.post(
            self._db_url(f"/_api/document/{coll}?overwriteMode=ignore"),
            data=json.dumps(docs),
        )
        resp.raise_for_status()


def load_nodes(client: ArangoClient, batch_size: int) -> int:
    nodes_path = DATA_DIR / "nodes.csv"
    with open(nodes_path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))

    total = 0
    for i in tqdm(range(0, len(rows), batch_size), desc="Nodes"):
        batch = rows[i : i + batch_size]
        docs = []
        for r in batch:
            try:
                age = int(r["age"]) if r["age"] else None
            except ValueError:
                age = None
            docs.append({
                "_key":   str(r["id"]),
                "id":     int(r["id"]),
                "gender": r["gender"] or None,
                "age":    age,
                "region": r["region"] or None,
            })
        client.bulk_insert("users", docs)
        total += len(batch)
    log.info("Loaded %d nodes", total)
    return total


def load_edges(client: ArangoClient, batch_size: int) -> int:
    edges_path = DATA_DIR / "edges.csv"
    with open(edges_path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))

    total = 0
    for i in tqdm(range(0, len(rows), batch_size), desc="Edges"):
        batch = rows[i : i + batch_size]
        docs = [
            {
                "_from": f"users/{r['src']}",
                "_to":   f"users/{r['dst']}",
            }
            for r in batch
        ]
        client.bulk_insert("knows", docs)
        total += len(batch)
    log.info("Loaded %d edges", total)
    return total


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--clear", action="store_true")
    args = parser.parse_args()

    client = ArangoClient()
    client.create_database()
    client.create_collection("users",  is_edge=False)
    client.create_collection("knows",  is_edge=True)

    if args.clear:
        log.info("Clearing collections …")
        client.clear_collection("knows")
        client.clear_collection("users")

    client.create_persistent_index("users", ["age"])

    t0 = time.perf_counter()
    node_count = load_nodes(client, args.batch_size)
    rel_count  = load_edges(client, args.batch_size)
    wall_s = time.perf_counter() - t0

    log.info("─" * 50)
    log.info("ArangoDB load complete")
    log.info("  Nodes:         %d  (%.0f/s)", node_count, node_count / wall_s)
    log.info("  Relationships: %d  (%.0f/s)", rel_count,  rel_count  / wall_s)
    log.info("  Wall time:     %.1f s", wall_s)
    log.info("─" * 50)


if __name__ == "__main__":
    main()
