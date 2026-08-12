"""
run_all.py
──────────
Single entry point for the CognoDB Graph Database Benchmarking Suite.

Runs the full pipeline:
  1. Download & prepare dataset  (data/download_dataset.py)
  2. Load data into each platform (loaders/load_*.py)
  3. Run all workload benchmarks  (workloads/bench_*.py)
  4. Generate charts & tables     (harness/reporter.py)

Usage:
  # Run everything
  python run_all.py

  # Run specific platforms only
  python run_all.py --platforms cognodb neo4j

  # Skip dataset download (if already downloaded)
  python run_all.py --skip-download

  # Skip data loading (if already loaded)
  python run_all.py --skip-load

  # Only run benchmarks (no load, no download)
  python run_all.py --bench-only

  # Dry run - validate credentials + connectivity without measuring
  python run_all.py --dry-run

Prerequisites:
  pip install -r requirements.txt
  Copy .env.example to .env and fill in your credentials
"""

from __future__ import annotations

import os
import sys
import json
import time
import logging
import importlib
import argparse
from pathlib import Path
from datetime import datetime, timezone

from dotenv import load_dotenv
from rich.console import Console
from rich.table import Table
from rich.panel import Panel

load_dotenv()
ROOT = Path(__file__).parent
sys.path.insert(0, str(ROOT))

console = Console()
log = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)s  %(message)s")

ALL_PLATFORMS = ["cognodb", "neo4j", "arangodb", "tigergraph", "falkordb"]

PLATFORM_LABELS = {
    "cognodb":    "CognoDB",
    "neo4j":      "Neo4j AuraDB",
    "arangodb":   "ArangoDB",
    "tigergraph": "TigerGraph",
    "falkordb":   "FalkorDB",
}


def step_banner(msg: str) -> None:
    console.print(Panel(f"[bold white]{msg}[/]", style="blue", expand=False))


def check_env_vars(platforms: list[str]) -> None:
    """Warn about missing env vars before running."""
    required = {
        "cognodb":    ["COGNODB_URI", "COGNODB_PASSWORD"],
        "neo4j":      ["NEO4J_URI", "NEO4J_PASSWORD"],
        "arangodb":   ["ARANGO_URL", "ARANGO_PASSWORD"],
        "tigergraph": ["TIGERGRAPH_HOST", "TIGERGRAPH_PASSWORD"],
        "falkordb":   ["FALKORDB_URI"],  # optional; defaults to localhost
    }
    missing = []
    for p in platforms:
        for var in required.get(p, []):
            if not os.environ.get(var):
                missing.append(f"  {var}  (needed for {p})")
    if missing:
        console.print("[bold yellow]⚠  Missing environment variables:[/bold yellow]")
        for m in missing:
            console.print(f"[yellow]{m}[/yellow]")
        console.print("\n  Copy .env.example -> .env and fill in credentials.\n")
        sys.exit(1)


def run_download(args) -> None:
    step_banner("Step 1/4 -- Download & prepare dataset")
    import subprocess
    cmd = [
        sys.executable,
        str(ROOT / "data" / "download_dataset.py"),
        "--max-nodes", str(os.getenv("DATASET_MAX_NODES", "50000")),
        "--max-edges", str(os.getenv("DATASET_MAX_EDGES", "200000")),
    ]
    result = subprocess.run(cmd, check=True)
    if result.returncode != 0:
        console.print("[bold red]Dataset download failed.[/bold red]")
        sys.exit(1)


def run_loader(platform: str, args) -> dict:
    """Run the data loader for `platform` and return ingest stats."""
    step_banner(f"Step 2/4 -- Loading data into {PLATFORM_LABELS[platform]}")
    loader_mod = importlib.import_module(f"loaders.load_{platform}")
    t0 = time.perf_counter()

    # Patch sys.argv so argparse in loaders behaves
    old_argv = sys.argv
    sys.argv = [f"load_{platform}.py"]
    if args.clear_data:
        sys.argv.append("--clear")
    try:
        loader_mod.main()
    except SystemExit:
        pass
    finally:
        sys.argv = old_argv

    wall_s = time.perf_counter() - t0

    # Read stats from pokec_sample/stats.txt
    stats_path = ROOT / "data" / "pokec_sample" / "stats.txt"
    node_count = rel_count = 0
    if stats_path.exists():
        for line in stats_path.read_text().splitlines():
            if line.startswith("nodes:"):
                node_count = int(line.split(":")[1].strip())
            elif line.startswith("relationships:"):
                rel_count = int(line.split(":")[1].strip())

    ingest = {
        "method": _loader_method(platform),
        "node_count": node_count,
        "relationship_count": rel_count,
        "wall_clock_s": round(wall_s, 2),
        "nodes_per_second": round(node_count / wall_s, 1) if wall_s > 0 else None,
        "rels_per_second":  round(rel_count  / wall_s, 1) if wall_s > 0 else None,
        "notes": "",
    }

    # Write sidecar ingest file so bench scripts can pick it up
    out_path = ROOT / "results" / "raw" / f"ingest_{platform}.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(ingest, indent=2), encoding="utf-8")
    return ingest


def _loader_method(platform: str) -> str:
    methods = {
        "cognodb":    "driver batching (batch_size=500, MERGE/UNWIND via Neo4j driver)",
        "neo4j":      "driver batching (batch_size=500, MERGE/UNWIND via Neo4j driver)",
        "arangodb":   "HTTP bulk insert via /_api/document (batch_size=500)",
        "tigergraph": "RESTPP loading job via CSV upload (batch_size=1000)",
        "falkordb":   "driver batching (batch_size=500, MERGE/UNWIND via Neo4j driver)",
    }
    return methods.get(platform, "unknown")


def run_benchmark(platform: str, args) -> None:
    """Run the benchmark script for `platform`."""
    step_banner(f"Step 3/4 -- Benchmarking {PLATFORM_LABELS[platform]}")
    bench_mod = importlib.import_module(f"workloads.bench_{platform}")
    old_argv = sys.argv
    sys.argv = [f"bench_{platform}.py"]
    try:
        bench_mod.main()
    except SystemExit:
        pass
    finally:
        sys.argv = old_argv


def run_report() -> None:
    step_banner("Step 4/4 -- Generating charts & tables")
    from harness import reporter
    reporter.main()


def dry_run(platforms: list[str]) -> None:
    """Check connectivity to each platform without running benchmarks."""
    console.print("[bold cyan]Dry-run: testing connectivity …[/bold cyan]\n")
    for p in platforms:
        label = PLATFORM_LABELS[p]
        try:
            if p in ("cognodb", "neo4j", "falkordb"):
                env_map = {
                    "cognodb": ("COGNODB_URI", "COGNODB_USER", "COGNODB_PASSWORD"),
                    "neo4j":   ("NEO4J_URI", "NEO4J_USER", "NEO4J_PASSWORD"),
                    "falkordb":("FALKORDB_URI", "FALKORDB_USER", "FALKORDB_PASSWORD"),
                }
                uri_key, user_key, pwd_key = env_map[p]
                from neo4j import GraphDatabase
                drv = GraphDatabase.driver(
                    os.environ.get(uri_key, "bolt://localhost:7687"),
                    auth=(os.environ.get(user_key, ""), os.environ.get(pwd_key, "")),
                )
                with drv.session() as s:
                    s.run("RETURN 1").consume()
                drv.close()
            elif p == "arangodb":
                import requests as req
                r = req.get(
                    os.environ["ARANGO_URL"] + "/_api/version",
                    auth=(os.environ.get("ARANGO_USER", "root"),
                          os.environ["ARANGO_PASSWORD"]),
                )
                r.raise_for_status()
            elif p == "tigergraph":
                import requests as req
                r = req.get(os.environ["TIGERGRAPH_HOST"] + "/api/ping",
                            timeout=10)
                r.raise_for_status()
            console.print(f"  [green]OK[/green] {label}")
        except Exception as exc:
            console.print(f"  [red]FAIL[/red] {label}: {exc}")


def print_summary(platforms: list[str]) -> None:
    """Print a summary table from the generated JSON files."""
    raw_dir = ROOT / "results" / "raw"
    table = Table(title="Benchmark Summary (p50 Latency in ms)", show_lines=True)
    table.add_column("Workload", style="bold")
    for p in platforms:
        table.add_column(PLATFORM_LABELS[p], justify="right")

    workloads = [
        "1-hop traversal", "2-hop traversal", "3-hop traversal",
        "point lookup", "filtered lookup", "aggregation",
    ]

    # Load results
    platform_data = {}
    for p in platforms:
        path = raw_dir / f"{p}.json"
        if path.exists():
            with open(path) as f:
                data = json.load(f)
            platform_data[p] = {w["workload"]: w for w in data.get("workloads", [])}
        else:
            platform_data[p] = {}

    for wl in workloads:
        row = [wl]
        for p in platforms:
            wd = platform_data[p].get(wl, {})
            p50 = wd.get("p50_ms")
            row.append(f"{p50:.1f}" if p50 is not None else "N/A")
        table.add_row(*row)

    console.print(table)


def main():
    parser = argparse.ArgumentParser(
        description="CognoDB Graph Database Benchmarking Suite",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--platforms", nargs="+",
        choices=ALL_PLATFORMS,
        default=ALL_PLATFORMS,
        help="Platforms to benchmark (default: all)",
    )
    parser.add_argument("--skip-download", action="store_true",
                        help="Skip dataset download (use existing CSVs)")
    parser.add_argument("--skip-load", action="store_true",
                        help="Skip data loading phase")
    parser.add_argument("--bench-only", action="store_true",
                        help="Skip download and load; only run benchmarks")
    parser.add_argument("--report-only", action="store_true",
                        help="Only regenerate charts/tables from existing JSON")
    parser.add_argument("--clear-data", action="store_true",
                        help="Clear existing data in each platform before loading")
    parser.add_argument("--dry-run", action="store_true",
                        help="Test connectivity only, no benchmarking")
    args = parser.parse_args()

    console.print(Panel.fit(
        "[bold cyan]CognoDB Graph Database Benchmarking Suite[/bold cyan]\n"
        "Wexa AI -- Take-Home Assignment\n"
        f"Platforms: {', '.join(args.platforms)}\n"
        f"Timestamp: {datetime.now(timezone.utc).isoformat()}",
        border_style="cyan",
    ))

    if args.dry_run:
        dry_run(args.platforms)
        return

    if args.report_only:
        run_report()
        return

    check_env_vars(args.platforms)

    t_total = time.perf_counter()

    # Step 1 – Download dataset
    if not args.skip_download and not args.bench_only:
        run_download(args)

    # Step 2 – Load data
    if not args.skip_load and not args.bench_only:
        for p in args.platforms:
            try:
                run_loader(p, args)
            except Exception as exc:
                console.print(f"[bold red]Load failed for {p}: {exc}[/bold red]")
                console.print("[yellow]Continuing to next platform …[/yellow]")

    # Step 3 – Benchmark
    for p in args.platforms:
        try:
            run_benchmark(p, args)
        except Exception as exc:
            console.print(f"[bold red]Benchmark failed for {p}: {exc}[/bold red]")
            console.print("[yellow]Continuing to next platform …[/yellow]")

    # Step 4 – Report
    run_report()

    # Summary table
    console.print()
    print_summary(args.platforms)

    elapsed = time.perf_counter() - t_total
    console.print(
        f"\n[bold green][OK] Full benchmark suite completed in {elapsed/60:.1f} minutes.[/bold green]"
    )
    console.print("  Results: [cyan]results/raw/[/cyan]")
    console.print("  Charts:  [cyan]results/charts/[/cyan]")
    console.print("  Tables:  [cyan]results/results_tables.md[/cyan]")


if __name__ == "__main__":
    main()
