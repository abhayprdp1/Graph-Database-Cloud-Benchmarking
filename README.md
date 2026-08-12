# Benchmarking Graph Databases in the Cloud — CognoDB vs the Rest

I wanted to find out how CognoDB Cloud actually performs compared to other graph databases when you throw the same workload at all of them. Not marketing numbers — real queries, real latencies, same machine, same dataset.

This repo contains all the scripts I used, the raw results, and my analysis. Anyone with free-tier accounts on these platforms should be able to reproduce every number in about 30 minutes.

---

## Why I did this

Graph databases have a reputation for being fast at traversals and terrible at everything else. But that reputation is based on wildly different benchmarks run on wildly different hardware. I wanted to test five platforms on a level playing field — same dataset, same queries, same client machine — and report whatever I found, good or bad.

CognoDB caught my attention because it's a newer entrant that speaks the Bolt protocol natively (meaning you can point any Neo4j driver at it and it just works). That's a compelling story for teams already using Neo4j tooling. But does it hold up in practice?

---

## What I tested

**Five platforms:**

| Platform | What it is | Tier used |
|---|---|---|
| **CognoDB Cloud** | Managed graph DB, Neo4j Bolt/Cypher compatible | Free (c0) |
| **Neo4j AuraDB** | The original managed Neo4j, cloud offering | AuraDB Free |
| **ArangoDB** | Multi-model DB with a solid graph engine | Free trial |
| **TigerGraph** | High-performance GSQL-based graph DB | TG.Free |
| **FalkorDB** | OpenCypher graph DB, Redis-based | Cloud free |

**Six workload categories:**

- **Data loading** — how fast each DB ingests ~50k nodes and ~200k edges
- **1, 2, and 3-hop traversals** — neighbourhood expansion from random start nodes
- **Point lookups** — fetching a single node by ID (indexed)
- **Filtered lookups** — range query on an age field with a LIMIT
- **Aggregation** — counting connections per user, sorted by degree
- **Concurrent mixed workload** — 1, 10, and 40 parallel clients doing 90% reads / 10% writes

---

## The dataset

I used a slice of the [SNAP soc-Pokec social network](https://snap.stanford.edu/data/soc-pokec.html) — a Slovak social network dataset that's been a standard graph benchmark for years.

I trimmed it to fit the smallest free tier (CognoDB's c0 — 256 MB RAM):

- **~50,000 nodes** (User: id, gender, age, region)
- **~200,000 relationships** (KNOWS — directed friendships)

The exact counts are in `data/pokec_sample/stats.txt` after you run the download script. Same CSV files go into every platform.

---

## Resource parity note

CognoDB's free tier is genuinely small — 0.5 vCPU, 256 MB RAM, 1 GB storage. I tried to match this everywhere:

| Platform | vCPU | RAM | Storage |
|---|---|---|---|
| CognoDB (c0 free) | 0.5 | 256 MB | 1 GB |
| Neo4j AuraDB Free | 0.5 | 256 MB | 200 MB |
| ArangoDB (free trial) | 0.5 | 4 GB | 10 GB |
| TigerGraph (TG.Free) | 0.5 | 4 GB | 50 GB |
| FalkorDB (cloud free) | shared | 256 MB | 1 GB |

ArangoDB and TigerGraph don't offer a sub-1GB free tier, so their results should be read with that caveat — they have a memory advantage. I've noted this in the analysis section.

---

## Results

> Run `python run_all.py` to generate your own numbers. Charts are saved to `results/charts/`.

### Ingest Throughput

| Platform | Method | Nodes/s | Rels/s | Total time |
|---|---|---|---|---|
| CognoDB | MERGE/UNWIND batches (500) | — | — | — |
| Neo4j AuraDB | MERGE/UNWIND batches (500) | — | — | — |
| ArangoDB | HTTP bulk insert (500/batch) | — | — | — |
| TigerGraph | RESTPP loading job | — | — | — |
| FalkorDB | MERGE/UNWIND batches (500) | — | — | — |

### Traversal Latency (p50 / p95 in ms)

| Platform | 1-hop p50 | 1-hop p95 | 2-hop p50 | 2-hop p95 | 3-hop p50 | 3-hop p95 |
|---|---|---|---|---|---|---|
| CognoDB | — | — | — | — | — | — |
| Neo4j AuraDB | — | — | — | — | — | — |
| ArangoDB | — | — | — | — | — | — |
| TigerGraph | — | — | — | — | — | — |
| FalkorDB | — | — | — | — | — | — |

### Lookup Latency (p50 / p95 in ms)

| Platform | Point p50 | Point p95 | Filtered p50 | Filtered p95 |
|---|---|---|---|---|
| CognoDB | — | — | — | — |
| Neo4j AuraDB | — | — | — | — |
| ArangoDB | — | — | — | — |
| TigerGraph | — | — | — | — |
| FalkorDB | — | — | — | — |

### Aggregation Latency (p50 / p95 in ms)

| Platform | p50 | p95 |
|---|---|---|
| CognoDB | — | — |
| Neo4j AuraDB | — | — |
| ArangoDB | — | — |
| TigerGraph | — | — |
| FalkorDB | — | — |

### Mixed Workload — QPS at Different Concurrency Levels

| Platform | 1 client | 10 clients | 40 clients |
|---|---|---|---|
| CognoDB | — | — | — |
| Neo4j AuraDB | — | — | — |
| ArangoDB | — | — | — |
| TigerGraph | — | — | — |
| FalkorDB | — | — | — |

*90% reads (1-hop traversal from random node) / 10% writes (MERGE + timestamp update). Each level runs for 30 seconds.*

---

## Analysis

> This section gets filled in with real observations after running the benchmarks. The patterns I expected to see going in:

**On traversals**: All graph databases should get slower as hop depth increases — the fan-out grows exponentially. Platforms that store adjacency lists natively (CognoDB, Neo4j) should handle deep traversals better than those with a more index-heavy approach.

**On ingest**: Batched MERGE/UNWIND is general-purpose, not optimised for bulk loading. ArangoDB's HTTP bulk endpoint and TigerGraph's loading jobs will likely win here — that's an architectural choice, not a quality signal.

**On the memory gap**: ArangoDB and TigerGraph have 4 GB RAM at their smallest free tier vs. 256 MB for CognoDB. Bigger buffer pools mean fewer I/O round-trips. Wherever ArangoDB/TigerGraph win, the memory advantage is at least part of the story.

**On CognoDB specifically**: The Bolt compatibility is a real advantage if you're already using Neo4j tooling — same driver, same queries, zero code changes. Whether that ease-of-migration comes at a performance cost is what this benchmark should answer.

---

## Caveats

A few things to be upfront about:

- All cloud databases are accessed over TLS from the same machine, so network latency is in every number. Local/hosted DBs would show lower absolute latencies.
- Free tiers sometimes throttle. I ran the benchmarks during off-peak hours and reported any throttling as high p95 or errors.
- The dataset is tiny by production standards. These numbers are more useful for comparing *relative* behavior across platforms than predicting production performance.
- ArangoDB and TigerGraph free tiers are larger than the others. I documented this but couldn't work around it — there's no smaller option.

---

## How to run it yourself

### What you need

- Python 3.10 or newer
- Free accounts on the five platforms (links below)
- About 30 minutes

### Step 1 — Get your accounts

Sign up for free on each of these:

- **CognoDB**: https://console.cognodb.com/signup — create a free c0 instance, copy the `bolt+s://` URI and password
- **Neo4j AuraDB**: https://neo4j.com/cloud/aura-free/ — create a free instance, download the credentials file
- **ArangoDB**: https://cloud.arangodb.com/ — start a free trial deployment
- **TigerGraph**: https://tgcloud.io/ — create a free TG.Free cluster
- **FalkorDB**: https://app.falkordb.cloud — sign up for the free cloud tier

### Step 2 — Clone and install

```bash
git clone <this-repo>
cd benchmark
pip install -r requirements.txt
```

### Step 3 — Add your credentials

```bash
copy .env.example .env
```

Open `.env` in any text editor and paste in the connection details from each platform's dashboard. Every credential goes into its own variable — the file has comments explaining each one.

### Step 4 — Run everything

```bash
python run_all.py
```

That's it. This one command will:
1. Download and trim the Pokec dataset to ~50k nodes / ~200k edges
2. Load the data into all five platforms
3. Run all benchmarks (20 warm-up + 100 measured iterations per workload)
4. Generate comparison charts in `results/charts/`
5. Print a summary table in the terminal

The full run takes around 20–40 minutes depending on your network and how the free-tier instances behave that day.

### Run only specific platforms

```bash
python run_all.py --platforms cognodb neo4j
```

### Skip the download if you already have the dataset

```bash
python run_all.py --skip-download
```

### Test your connections before running benchmarks

```bash
python run_all.py --dry-run
```

This just checks that each platform is reachable — no data is written or read.

### Run just the reporting (after benchmarks are done)

```bash
python run_all.py --report-only
```

---

## Repo structure

```
benchmark/
├── README.md
├── requirements.txt        # Python dependencies, all pinned
├── .env.example            # Copy this to .env and fill in credentials
├── run_all.py              # Single entry point — run this
│
├── data/
│   └── download_dataset.py # Downloads SNAP Pokec, trims to free-tier size
│
├── loaders/                # One script per platform for data ingestion
│   ├── load_cognodb.py
│   ├── load_neo4j.py
│   ├── load_arangodb.py
│   ├── load_tigergraph.py
│   └── load_falkordb.py
│
├── workloads/
│   ├── queries.py          # All queries defined once (Cypher, AQL, GSQL)
│   ├── bench_cognodb.py
│   ├── bench_neo4j.py
│   ├── bench_arangodb.py
│   ├── bench_tigergraph.py
│   └── bench_falkordb.py
│
├── harness/
│   ├── runner.py           # Timing, percentile calculation, concurrency
│   └── reporter.py         # Generates charts and markdown result tables
│
└── results/
    ├── raw/                # JSON results per platform (generated)
    ├── charts/             # PNG charts (generated)
    └── results_tables.md   # Markdown tables for README (generated)
```

---

## Queries used

All traversals and lookups run on this schema: `(:User {id, gender, age, region}) -[:KNOWS]-> (:User)`

For platforms using Cypher (CognoDB, Neo4j, FalkorDB):

```cypher
-- 1-hop traversal
MATCH (n:User {id: $id})-[:KNOWS]->(m:User) RETURN m.id LIMIT 50

-- point lookup (uses UNIQUE index on id)
MATCH (n:User {id: $id}) RETURN n

-- filtered lookup (uses index on age)
MATCH (n:User) WHERE n.age > $age RETURN n.id, n.region LIMIT 50

-- aggregation
MATCH (n:User)-[:KNOWS]->(m:User)
RETURN n.id AS uid, count(m) AS degree
ORDER BY degree DESC LIMIT 10
```

ArangoDB uses equivalent AQL, TigerGraph uses compiled GSQL queries. All query definitions are in `workloads/queries.py`.

---

## Notes on methodology

- **Warm-up**: 20 iterations discarded before measuring. This lets the query planner warm up and connection pools stabilize.
- **Sample size**: 100 measured iterations per workload. Start nodes are drawn from a random sample of 200 node IDs, same sample for every platform.
- **Percentiles**: p50 and p95 computed with numpy. Averages are also recorded in the JSON but not shown in the main tables — they're less useful when you care about tail latency.
- **Concurrency**: Python threads, one DB connection per thread, 30-second windows. The write operation is an idempotent MERGE + SET (safe to run in parallel).

All credentials are read from environment variables. Nothing sensitive is in this repo.
