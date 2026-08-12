"""
queries.py
──────────
Shared query catalog for every platform.

Each entry defines:
  - workload : short display name (matches keys in result JSON)
  - category : one of traversals / lookups / aggregations
  - cypher   : Cypher string (used by CognoDB, Neo4j, Memgraph)
  - aql      : ArangoDB AQL string
  - gsql     : TigerGraph GSQL / REST template

All queries run on the Pokec social-network schema:
  (:User {id, gender, age, region}) -[:KNOWS]-> (:User)
"""

from __future__ import annotations

# ─── Schema constants ─────────────────────────────────────────────────────────
NODE_LABEL       = "User"
REL_TYPE         = "KNOWS"
ARANGO_COLL      = "users"
ARANGO_EDGE_COLL = "knows"


# ─── Cypher (CognoDB / Neo4j AuraDB / Memgraph) ───────────────────────────────

CYPHER = {
    "1-hop traversal": (
        "MATCH (n:User {id: $id})-[:KNOWS]->(m:User) RETURN m.id LIMIT 50"
    ),
    "2-hop traversal": (
        "MATCH (n:User {id: $id})-[:KNOWS*2]->(m:User) RETURN m.id LIMIT 50"
    ),
    "3-hop traversal": (
        "MATCH (n:User {id: $id})-[:KNOWS*3]->(m:User) RETURN m.id LIMIT 50"
    ),
    "point lookup": (
        "MATCH (n:User {id: $id}) RETURN n"
    ),
    "filtered lookup": (
        "MATCH (n:User) WHERE n.age > $age RETURN n.id, n.region LIMIT 50"
    ),
    "aggregation": (
        "MATCH (n:User)-[:KNOWS]->(m:User) "
        "RETURN n.id AS uid, count(m) AS degree "
        "ORDER BY degree DESC LIMIT 10"
    ),
    # Read query used in mixed concurrency workload
    "mixed read": (
        "MATCH (n:User {id: $id})-[:KNOWS]->(m:User) RETURN m.id LIMIT 20"
    ),
    # Write query used in mixed concurrency workload (idempotent upsert)
    "mixed write": (
        "MERGE (n:User {id: $id}) "
        "SET n.last_seen = $ts "
        "RETURN n.id"
    ),
}

# ─── AQL (ArangoDB) ───────────────────────────────────────────────────────────

AQL = {
    "1-hop traversal": (
        "FOR v IN 1..1 OUTBOUND @start_id knows RETURN v._key"
    ),
    "2-hop traversal": (
        "FOR v IN 2..2 OUTBOUND @start_id knows RETURN v._key"
    ),
    "3-hop traversal": (
        "FOR v IN 3..3 OUTBOUND @start_id knows RETURN v._key"
    ),
    "point lookup": (
        "RETURN DOCUMENT('users', @id)"
    ),
    "filtered lookup": (
        "FOR u IN users FILTER u.age > @age LIMIT 50 RETURN {id: u._key, region: u.region}"
    ),
    "aggregation": (
        "FOR e IN knows "
        "COLLECT uid = e._from INTO grp "
        "LET degree = LENGTH(grp) "
        "SORT degree DESC LIMIT 10 "
        "RETURN {uid, degree}"
    ),
    "mixed read": (
        "FOR v IN 1..1 OUTBOUND @start_id knows LIMIT 20 RETURN v._key"
    ),
    "mixed write": (
        "UPDATE @id WITH {last_seen: @ts} IN users RETURN NEW._key"
    ),
}

# ─── GSQL / TigerGraph REST++ endpoints ───────────────────────────────────────
# TigerGraph uses pre-installed queries exposed as REST endpoints.
# We define the query names and their param templates here.

GSQL_QUERIES = {
    "1-hop traversal":  {"name": "one_hop",    "params": lambda uid: {"p": uid}},
    "2-hop traversal":  {"name": "two_hop",    "params": lambda uid: {"p": uid}},
    "3-hop traversal":  {"name": "three_hop",  "params": lambda uid: {"p": uid}},
    "point lookup":     {"name": "point_lookup","params": lambda uid: {"p": uid}},
    "filtered lookup":  {"name": "filtered_lookup", "params": lambda age: {"min_age": age}},
    "aggregation":      {"name": "top_degree", "params": lambda: {}},
    "mixed read":       {"name": "one_hop",    "params": lambda uid: {"p": uid}},
    "mixed write":      {"name": "update_user","params": lambda uid, ts: {"p": uid, "ts": ts}},
}

# GSQL source strings installed on TigerGraph before benchmarking
GSQL_SOURCE = {
    "one_hop": """
        CREATE QUERY one_hop(VERTEX<User> p) FOR GRAPH BenchmarkGraph {
          SetAccum<VERTEX> @@result;
          Start = {p};
          Nbrs = SELECT t FROM Start:s -(KNOWS:e)-> :t
                 ACCUM @@result += t LIMIT 50;
          PRINT @@result;
        }
    """,
    "two_hop": """
        CREATE QUERY two_hop(VERTEX<User> p) FOR GRAPH BenchmarkGraph {
          SetAccum<VERTEX> @@result;
          Start = {p};
          Hop1 = SELECT t FROM Start:s -(KNOWS:e)-> :t;
          Hop2 = SELECT t FROM Hop1:s -(KNOWS:e)-> :t ACCUM @@result += t LIMIT 50;
          PRINT @@result;
        }
    """,
    "three_hop": """
        CREATE QUERY three_hop(VERTEX<User> p) FOR GRAPH BenchmarkGraph {
          SetAccum<VERTEX> @@result;
          Start = {p};
          Hop1 = SELECT t FROM Start:s -(KNOWS:e)-> :t;
          Hop2 = SELECT t FROM Hop1:s  -(KNOWS:e)-> :t;
          Hop3 = SELECT t FROM Hop2:s  -(KNOWS:e)-> :t ACCUM @@result += t LIMIT 50;
          PRINT @@result;
        }
    """,
    "point_lookup": """
        CREATE QUERY point_lookup(VERTEX<User> p) FOR GRAPH BenchmarkGraph {
          Start = {p};
          PRINT Start;
        }
    """,
    "filtered_lookup": """
        CREATE QUERY filtered_lookup(INT min_age) FOR GRAPH BenchmarkGraph {
          SetAccum<VERTEX> @@result;
          All = {User.*};
          Filtered = SELECT u FROM All:u WHERE u.age > min_age ACCUM @@result += u LIMIT 50;
          PRINT @@result;
        }
    """,
    "top_degree": """
        CREATE QUERY top_degree() FOR GRAPH BenchmarkGraph {
          SumAccum<INT> @degree;
          All = {User.*};
          All = SELECT s FROM All:s -(KNOWS:e)-> :t ACCUM s.@degree += 1;
          All = SELECT s FROM All:s ORDER BY s.@degree DESC LIMIT 10;
          PRINT All[All.@degree];
        }
    """,
    "update_user": """
        CREATE QUERY update_user(VERTEX<User> p, STRING ts) FOR GRAPH BenchmarkGraph {
          Start = {p};
          UPDATE s FROM Start:s SET s.last_seen = ts;
          PRINT Start;
        }
    """,
}
