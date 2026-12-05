import json, os, re
from collections import defaultdict
from pathlib import Path
from neo4j import GraphDatabase

data = json.loads(Path("data/graph_full.json").read_text(encoding="utf-8"))
ok = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
with driver.session() as s:
    if s.run("MATCH (n) RETURN count(n) AS c").single()["c"] > 0:
        raise SystemExit("La base n'est pas vide : utilise une instance neuve.")
    groups = defaultdict(list)
    for n in data["nodes"]:
        groups[tuple(sorted(n["labels"]))].append({"eid": n["id"], "props": n["props"]})
    for labels, rows in groups.items():
        assert all(ok.match(l) for l in labels), labels
        lab = ":".join(f"`{l}`" for l in labels)
        for i in range(0, len(rows), 500):
            s.run(f"UNWIND $rows AS r CREATE (n:{lab}) SET n = r.props SET n.__eid = r.eid", rows=rows[i:i + 500]).consume()
    by_type = defaultdict(list)
    for r in data["relationships"]:
        by_type[r["type"]].append({"src": r["src"], "dst": r["dst"], "props": r["props"]})
    for t, rows in by_type.items():
        assert ok.match(t), t
        for i in range(0, len(rows), 500):
            s.run(f"UNWIND $rows AS r MATCH (a {{__eid: r.src}}), (b {{__eid: r.dst}}) "
                  f"CREATE (a)-[x:`{t}`]->(b) SET x = r.props", rows=rows[i:i + 500]).consume()
    s.run("MATCH (n) REMOVE n.__eid").consume()
    n = s.run("MATCH (n) RETURN count(n) AS c").single()["c"]
    r = s.run("MATCH ()-[r]->() RETURN count(r) AS c").single()["c"]
print(f"Graphe recree : {n} noeuds, {r} relations (attendu : {len(data['nodes'])} et {len(data['relationships'])})")
driver.close()
