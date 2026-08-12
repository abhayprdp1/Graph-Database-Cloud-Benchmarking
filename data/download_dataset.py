"""
download_dataset.py
───────────────────
Downloads a reproducible subset of the SNAP soc-Pokec social network,
trims it to fit free-tier limits, and writes:
  data/pokec_sample/nodes.csv
  data/pokec_sample/edges.csv

Source: https://snap.stanford.edu/data/soc-pokec.html
  • soc-pokec-profiles.txt.gz  -- user profiles (node attributes)
  • soc-pokec-relationships.txt.gz -- directed friendship edges

Usage:
  python data/download_dataset.py [--max-nodes 50000] [--max-edges 200000]
"""

import os
import csv
import gzip
import random
import logging
import argparse
import urllib.request
from pathlib import Path

logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)s  %(message)s")
log = logging.getLogger(__name__)

PROFILES_URL = "https://snap.stanford.edu/data/soc-pokec-profiles.txt.gz"
EDGES_URL    = "https://snap.stanford.edu/data/soc-pokec-relationships.txt.gz"

OUT_DIR = Path(__file__).parent / "pokec_sample"

# Column indices in the profiles file (0-based)
# Full schema: https://snap.stanford.edu/data/soc-pokec-readme.txt
# We keep only what matters for the benchmark queries.
PROFILE_COLS = {
    "id":         0,
    "gender":     3,
    "age":        7,
    "region":     8,
}


def download(url: str, dest: Path) -> None:
    if dest.exists():
        log.info("Already downloaded: %s", dest.name)
        return
    log.info("Downloading %s  ->  %s", url, dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    urllib.request.urlretrieve(url, dest)
    log.info("Done: %s", dest)


def load_nodes(gz_path: Path, max_nodes: int) -> dict[int, dict]:
    """Parse the profiles file and return a dict of node_id -> attributes."""
    log.info("Parsing node profiles …")
    nodes: dict[int, dict] = {}
    with gzip.open(gz_path, "rt", encoding="latin-1") as fh:
        for line in fh:
            parts = line.rstrip("\n").split("\t")
            if len(parts) < max(PROFILE_COLS.values()) + 1:
                continue
            nid = int(parts[PROFILE_COLS["id"]])
            try:
                age = int(parts[PROFILE_COLS["age"]]) if parts[PROFILE_COLS["age"]] else None
            except ValueError:
                age = None
            nodes[nid] = {
                "id":     nid,
                "gender": parts[PROFILE_COLS["gender"]] or None,
                "age":    age,
                "region": parts[PROFILE_COLS["region"]] or None,
            }
            if len(nodes) >= max_nodes:
                break
    log.info("Loaded %d node profiles", len(nodes))
    return nodes


def load_edges(gz_path: Path, valid_nodes: set[int], max_edges: int) -> list[tuple[int, int]]:
    """Parse the relationships file, keeping only edges within valid_nodes."""
    log.info("Parsing edges …")
    edges: list[tuple[int, int]] = []
    seen: set[tuple[int, int]] = set()
    with gzip.open(gz_path, "rt", encoding="latin-1") as fh:
        for line in fh:
            parts = line.strip().split("\t")
            if len(parts) < 2:
                continue
            try:
                src, dst = int(parts[0]), int(parts[1])
            except ValueError:
                continue
            if src in valid_nodes and dst in valid_nodes and (src, dst) not in seen:
                edges.append((src, dst))
                seen.add((src, dst))
                if len(edges) >= max_edges:
                    break
    log.info("Loaded %d edges", len(edges))
    return edges


def trim_to_connected(nodes: dict, edges: list[tuple]) -> tuple[dict, list]:
    """
    Keep only nodes that appear in at least one edge (connected subgraph),
    to avoid isolated nodes polluting traversal benchmarks.
    """
    connected = set()
    for s, d in edges:
        connected.add(s)
        connected.add(d)
    nodes = {k: v for k, v in nodes.items() if k in connected}
    return nodes, edges


def write_csv(nodes: dict, edges: list, out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    nodes_path = out_dir / "nodes.csv"
    edges_path = out_dir / "edges.csv"

    log.info("Writing %s …", nodes_path)
    with open(nodes_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["id", "gender", "age", "region"])
        writer.writeheader()
        writer.writerows(nodes.values())

    log.info("Writing %s …", edges_path)
    with open(edges_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["src", "dst"])
        writer.writerows(edges)

    log.info("[OK] nodes.csv: %d rows | edges.csv: %d rows", len(nodes), len(edges))


def write_stats(nodes: dict, edges: list, out_dir: Path) -> None:
    """Write a small stats.txt so README can reference exact counts."""
    stats_path = out_dir / "stats.txt"
    with open(stats_path, "w") as f:
        f.write(f"nodes: {len(nodes)}\n")
        f.write(f"relationships: {len(edges)}\n")
        f.write(f"source: SNAP soc-Pokec (https://snap.stanford.edu/data/soc-pokec.html)\n")
    log.info("Stats written to %s", stats_path)


def main():
    parser = argparse.ArgumentParser(description="Download & prepare Pokec benchmark dataset")
    parser.add_argument("--max-nodes", type=int, default=int(os.getenv("DATASET_MAX_NODES", 50000)))
    parser.add_argument("--max-edges", type=int, default=int(os.getenv("DATASET_MAX_EDGES", 200000)))
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducibility")
    args = parser.parse_args()

    random.seed(args.seed)
    cache_dir = OUT_DIR / ".cache"
    cache_dir.mkdir(parents=True, exist_ok=True)

    profiles_gz = cache_dir / "soc-pokec-profiles.txt.gz"
    edges_gz    = cache_dir / "soc-pokec-relationships.txt.gz"

    download(PROFILES_URL, profiles_gz)
    download(EDGES_URL,    edges_gz)

    nodes = load_nodes(profiles_gz, args.max_nodes)
    edges = load_edges(edges_gz, set(nodes.keys()), args.max_edges)
    nodes, edges = trim_to_connected(nodes, edges)

    write_csv(nodes, edges, OUT_DIR)
    write_stats(nodes, edges, OUT_DIR)

    log.info("Dataset ready in %s", OUT_DIR)


if __name__ == "__main__":
    main()
