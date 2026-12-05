import json, os
from pathlib import Path
from neo4j import GraphDatabase

path = Path(__file__).resolve().parent.parent / "data/metadata/synthea_metadata.json"
entries = json.loads(path.read_text(encoding="utf-8"))
driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
with driver.session() as s:
    for e in entries:
        s.run("""MERGE (d:LHDataset {name: $name})
                 SET d.table = $table, d.rows = $rows
                 MERGE (f:LHFormat {name: $format})
                 MERGE (d)-[:HAS_FORMAT]->(f)""",
              name=e["file"], table=e.get("table"), rows=e.get("rows"), format=e.get("format")).consume()
        for c in e.get("columns", []):
            s.run("""MATCH (d:LHDataset {name: $name})
                     MERGE (d)-[:HAS_COLUMN]->(c:LHColumn {id: $id})
                     SET c.name = $col, c.type = $type, c.missing_pct = $missing""",
                  name=e["file"], id=e["file"] + "." + c["name"], col=c["name"],
                  type=c.get("type"), missing=c.get("missing_pct")).consume()
    print("Datasets :", s.run("MATCH (d:LHDataset) RETURN count(d)").single()[0])
    print("Colonnes :", s.run("MATCH (c:LHColumn) RETURN count(c)").single()[0])
driver.close()
