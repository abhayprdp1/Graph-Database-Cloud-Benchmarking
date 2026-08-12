"""
reporter.py
───────────
Reads all JSON result files from results/raw/ and produces:
  1. A consolidated results.json
  2. Markdown tables for README.md insertion
  3. Matplotlib bar/line charts saved to results/charts/

Usage:
  python harness/reporter.py                 # generate all outputs
  python harness/reporter.py --validate      # check JSON files only
"""

from __future__ import annotations

import json
import argparse
import math
from pathlib import Path
from typing import Any

import numpy as np
import matplotlib
matplotlib.use("Agg")   # headless -- no display needed
import matplotlib.pyplot as plt
import matplotlib.ticker as ticker

ROOT     = Path(__file__).parent.parent
RAW_DIR  = ROOT / "results" / "raw"
CHART_DIR= ROOT / "results" / "charts"

PLATFORMS = ["CognoDB", "Neo4j AuraDB", "ArangoDB", "TigerGraph", "Memgraph"]
COLORS    = ["#4F8EF7", "#F76B4F", "#4FC9A4", "#F7C84F", "#9B59B6"]
PLATFORM_COLOR = dict(zip(PLATFORMS, COLORS))

# ──────────────────────────────────────────────────────────────────────────────
# Loading
# ──────────────────────────────────────────────────────────────────────────────

def load_raw(raw_dir: Path = RAW_DIR) -> dict[str, Any]:
    """Load all result JSON files keyed by platform name."""
    results: dict[str, Any] = {}
    for f in sorted(raw_dir.glob("*.json")):
        with open(f, encoding="utf-8") as fh:
            data = json.load(fh)
        platform = data.get("platform", f.stem)
        results[platform] = data
    return results


def validate(raw_dir: Path = RAW_DIR) -> bool:
    """Return True if all JSON files parse correctly."""
    ok = True
    for f in raw_dir.glob("*.json"):
        try:
            with open(f) as fh:
                json.load(fh)
            print(f"  [OK] {f.name}")
        except json.JSONDecodeError as exc:
            print(f"  [FAIL] {f.name}: {exc}")
            ok = False
    return ok


# ──────────────────────────────────────────────────────────────────────────────
# Markdown tables
# ──────────────────────────────────────────────────────────────────────────────

def fmt(val: float, unit: str = "ms") -> str:
    if val is None or (isinstance(val, float) and math.isnan(val)):
        return "N/A"
    return f"{val:.1f} {unit}"


def ingest_table(results: dict) -> str:
    header = "| Platform | Load Method | Nodes/s | Rels/s | Total time |"
    sep    = "|----------|------------|---------|--------|------------|"
    rows   = [header, sep]
    for p in PLATFORMS:
        d = results.get(p, {}).get("ingest", {})
        rows.append(
            f"| {p} | {d.get('method','N/A')} | {fmt(d.get('nodes_per_second'), '')} | "
            f"{fmt(d.get('rels_per_second'),'')} | {fmt(d.get('wall_clock_s'),'s')} |"
        )
    return "\n".join(rows)


def traversal_table(results: dict) -> str:
    hops   = ["1-hop traversal", "2-hop traversal", "3-hop traversal"]
    header = "| Platform | " + " | ".join(f"{h} p50 | {h} p95" for h in hops) + " |"
    sep    = "|----------| " + " | ".join(["-----|-----"] * len(hops)) + " |"
    rows   = [header, sep]
    for p in PLATFORMS:
        wloads = {w["workload"]: w for w in results.get(p, {}).get("workloads", [])}
        cells  = []
        for h in hops:
            w = wloads.get(h, {})
            cells.append(f"{fmt(w.get('p50_ms'))} | {fmt(w.get('p95_ms'))}")
        rows.append(f"| {p} | " + " | ".join(cells) + " |")
    return "\n".join(rows)


def lookup_table(results: dict) -> str:
    queries = ["point lookup", "filtered lookup"]
    header  = "| Platform | " + " | ".join(f"{q} p50 | {q} p95" for q in queries) + " |"
    sep     = "|----------| " + " | ".join(["-----|-----"] * len(queries)) + " |"
    rows    = [header, sep]
    for p in PLATFORMS:
        wloads = {w["workload"]: w for w in results.get(p, {}).get("workloads", [])}
        cells  = []
        for q in queries:
            w = wloads.get(q, {})
            cells.append(f"{fmt(w.get('p50_ms'))} | {fmt(w.get('p95_ms'))}")
        rows.append(f"| {p} | " + " | ".join(cells) + " |")
    return "\n".join(rows)


def aggregation_table(results: dict) -> str:
    header = "| Platform | Aggregation p50 | Aggregation p95 |"
    sep    = "|----------|----------------|----------------|"
    rows   = [header, sep]
    for p in PLATFORMS:
        wloads = {w["workload"]: w for w in results.get(p, {}).get("workloads", [])}
        w = wloads.get("aggregation", {})
        rows.append(f"| {p} | {fmt(w.get('p50_ms'))} | {fmt(w.get('p95_ms'))} |")
    return "\n".join(rows)


def concurrency_table(results: dict) -> str:
    conc_levels = [1, 10, 40]
    header = "| Platform | " + " | ".join(f"{c} clients QPS" for c in conc_levels) + " |"
    sep    = "|----------| " + " | ".join(["-----"] * len(conc_levels)) + " |"
    rows   = [header, sep]
    for p in PLATFORMS:
        conc_data = {c["concurrency"]: c for c in results.get(p, {}).get("concurrency", [])}
        cells = []
        for c in conc_levels:
            cd = conc_data.get(c, {})
            qps = cd.get("qps")
            cells.append(fmt(qps, "q/s") if qps is not None else "N/A")
        rows.append(f"| {p} | " + " | ".join(cells) + " |")
    return "\n".join(rows)


def footprint_table(results: dict) -> str:
    header = "| Platform | vCPU | RAM | Storage | Data size on disk | Notes |"
    sep    = "|----------|------|-----|---------|-------------------|-------|"
    rows   = [header, sep]
    for p in PLATFORMS:
        sp = results.get(p, {}).get("specs", {})
        rows.append(
            f"| {p} | {sp.get('vcpu','N/A')} | {sp.get('ram','N/A')} | "
            f"{sp.get('storage','N/A')} | {sp.get('data_size_on_disk','not observable')} | "
            f"{sp.get('notes','')} |"
        )
    return "\n".join(rows)


# ──────────────────────────────────────────────────────────────────────────────
# Charts
# ──────────────────────────────────────────────────────────────────────────────

def chart_traversal_latency(results: dict, out_dir: Path) -> None:
    """Grouped bar chart: p50 and p95 traversal latency per hop depth."""
    hops   = ["1-hop traversal", "2-hop traversal", "3-hop traversal"]
    pforms = [p for p in PLATFORMS if p in results]
    x      = np.arange(len(hops))
    width  = 0.8 / len(pforms)

    fig, (ax_p50, ax_p95) = plt.subplots(1, 2, figsize=(14, 5))
    for i, p in enumerate(pforms):
        wloads = {w["workload"]: w for w in results[p].get("workloads", [])}
        p50 = [wloads.get(h, {}).get("p50_ms", 0) or 0 for h in hops]
        p95 = [wloads.get(h, {}).get("p95_ms", 0) or 0 for h in hops]
        ax_p50.bar(x + i * width, p50, width, label=p, color=PLATFORM_COLOR.get(p))
        ax_p95.bar(x + i * width, p95, width, label=p, color=PLATFORM_COLOR.get(p))

    for ax, title in [(ax_p50, "p50 Latency"), (ax_p95, "p95 Latency")]:
        ax.set_title(f"Traversal {title} (ms)")
        ax.set_xticks(x + width * (len(pforms) - 1) / 2)
        ax.set_xticklabels(["1-hop", "2-hop", "3-hop"])
        ax.set_ylabel("ms")
        ax.yaxis.set_minor_locator(ticker.AutoMinorLocator())
        ax.legend()
        ax.grid(axis="y", linestyle="--", alpha=0.4)

    fig.suptitle("Graph Traversal Latency by Hop Depth", fontsize=14, fontweight="bold")
    fig.tight_layout()
    path = out_dir / "traversal_latency.png"
    fig.savefig(path, dpi=150)
    plt.close(fig)
    print(f"  [OK] {path}")


def chart_concurrency_sweep(results: dict, out_dir: Path) -> None:
    """Line chart: QPS vs concurrency for each platform."""
    conc_levels = [1, 10, 40]
    pforms = [p for p in PLATFORMS if p in results]

    fig, ax = plt.subplots(figsize=(9, 5))
    for p in pforms:
        conc_data = {c["concurrency"]: c for c in results[p].get("concurrency", [])}
        ys = [conc_data.get(c, {}).get("qps", None) for c in conc_levels]
        valid = [(x, y) for x, y in zip(conc_levels, ys) if y is not None]
        if valid:
            xs_, ys_ = zip(*valid)
            ax.plot(xs_, ys_, marker="o", label=p, color=PLATFORM_COLOR.get(p), linewidth=2)

    ax.set_title("Mixed-Workload Throughput vs. Concurrency (90 % reads)", fontsize=13, fontweight="bold")
    ax.set_xlabel("Concurrent Clients")
    ax.set_ylabel("Queries per Second")
    ax.set_xticks(conc_levels)
    ax.legend()
    ax.grid(linestyle="--", alpha=0.4)
    fig.tight_layout()
    path = out_dir / "concurrency_sweep.png"
    fig.savefig(path, dpi=150)
    plt.close(fig)
    print(f"  [OK] {path}")


def chart_ingest_throughput(results: dict, out_dir: Path) -> None:
    """Horizontal bar chart: nodes/s and rels/s for each platform."""
    pforms = [p for p in PLATFORMS if p in results]
    n_ps   = [results[p]["ingest"].get("nodes_per_second", 0) or 0 for p in pforms]
    r_ps   = [results[p]["ingest"].get("rels_per_second", 0) or 0 for p in pforms]
    y      = np.arange(len(pforms))

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 4))
    colors = [PLATFORM_COLOR.get(p, "#888") for p in pforms]

    ax1.barh(y, n_ps, color=colors)
    ax1.set_yticks(y); ax1.set_yticklabels(pforms)
    ax1.set_xlabel("Nodes / second")
    ax1.set_title("Ingest Throughput -- Nodes/s")
    ax1.grid(axis="x", linestyle="--", alpha=0.4)

    ax2.barh(y, r_ps, color=colors)
    ax2.set_yticks(y); ax2.set_yticklabels(pforms)
    ax2.set_xlabel("Relationships / second")
    ax2.set_title("Ingest Throughput -- Relationships/s")
    ax2.grid(axis="x", linestyle="--", alpha=0.4)

    fig.suptitle("Data Ingest Throughput Comparison", fontsize=13, fontweight="bold")
    fig.tight_layout()
    path = out_dir / "ingest_throughput.png"
    fig.savefig(path, dpi=150)
    plt.close(fig)
    print(f"  [OK] {path}")


def chart_lookup_aggregation(results: dict, out_dir: Path) -> None:
    """Bar chart for lookup and aggregation p50/p95."""
    workloads = ["point lookup", "filtered lookup", "aggregation"]
    pforms    = [p for p in PLATFORMS if p in results]
    x         = np.arange(len(workloads))
    width     = 0.8 / len(pforms)

    fig, ax = plt.subplots(figsize=(11, 5))
    for i, p in enumerate(pforms):
        wmap = {w["workload"]: w for w in results[p].get("workloads", [])}
        p50  = [wmap.get(w, {}).get("p50_ms", 0) or 0 for w in workloads]
        ax.bar(x + i * width, p50, width, label=p, color=PLATFORM_COLOR.get(p))

    ax.set_title("Lookup & Aggregation p50 Latency (ms)", fontsize=13, fontweight="bold")
    ax.set_xticks(x + width * (len(pforms) - 1) / 2)
    ax.set_xticklabels(["Point Lookup", "Filtered Lookup", "Aggregation"])
    ax.set_ylabel("ms (p50)")
    ax.legend()
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    fig.tight_layout()
    path = out_dir / "lookup_aggregation.png"
    fig.savefig(path, dpi=150)
    plt.close(fig)
    print(f"  [OK] {path}")


# ──────────────────────────────────────────────────────────────────────────────
# Consolidated JSON + full markdown block
# ──────────────────────────────────────────────────────────────────────────────

def generate_markdown_block(results: dict) -> str:
    return "\n\n".join([
        "## Ingest Throughput\n\n" + ingest_table(results),
        "## Traversal Latency\n\n" + traversal_table(results),
        "## Lookup Latency\n\n" + lookup_table(results),
        "## Aggregation Latency\n\n" + aggregation_table(results),
        "## Mixed Workload -- Concurrency Sweep\n\n" + concurrency_table(results),
        "## Instance Footprint\n\n" + footprint_table(results),
    ])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--validate", action="store_true", help="Only validate JSON files")
    args = parser.parse_args()

    if args.validate:
        ok = validate()
        raise SystemExit(0 if ok else 1)

    print("Loading result files …")
    results = load_raw()
    if not results:
        print("No result files found in results/raw/. Run the benchmark scripts first.")
        raise SystemExit(1)

    CHART_DIR.mkdir(parents=True, exist_ok=True)

    print("\nGenerating charts …")
    chart_traversal_latency(results, CHART_DIR)
    chart_concurrency_sweep(results, CHART_DIR)
    chart_ingest_throughput(results, CHART_DIR)
    chart_lookup_aggregation(results, CHART_DIR)

    # Write consolidated JSON
    out_json = ROOT / "results" / "consolidated.json"
    with open(out_json, "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2)
    print(f"\n  [OK] Consolidated JSON -> {out_json}")

    # Write markdown tables
    md_block = generate_markdown_block(results)
    out_md = ROOT / "results" / "results_tables.md"
    with open(out_md, "w", encoding="utf-8") as f:
        f.write(md_block)
    print(f"  [OK] Markdown tables -> {out_md}")

    print("\nDone. Copy results_tables.md content into README.md if desired.")


if __name__ == "__main__":
    main()
