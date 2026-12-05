import json, os
from pathlib import Path
from neo4j import GraphDatabase

driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
with driver.session() as s:
    nodes = s.run("MATCH (n) RETURN elementId(n) AS id, labels(n) AS labels, properties(n) AS props").data()
    rels = s.run("MATCH (a)-[r]->(b) RETURN elementId(a) AS src, elementId(b) AS dst, type(r) AS type, properties(r) AS props").data()
Path("data").mkdir(exist_ok=True)
Path("data/graph_full.json").write_text(
    json.dumps({"nodes": nodes, "relationships": rels}, ensure_ascii=False, default=str), encoding="utf-8")
print(f"{len(nodes)} noeuds, {len(rels)} relations -> data/graph_full.json")
driver.close()
