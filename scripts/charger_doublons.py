import ast, os
from pathlib import Path
from neo4j import GraphDatabase

lines = Path("resultats.txt").read_text(encoding="utf-8").splitlines()
groups = [ast.literal_eval(l[2:]) for l in lines if l.startswith("- [")]
driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
with driver.session() as s:
    for i, files in enumerate(groups, 1):
        s.run("""MERGE (g:LHDuplicateGroup {id:$id}) SET g.size=size($files)
                 WITH g UNWIND $files AS k
                 MERGE (f:LHFile {key:k}) SET f.name=split(k,'/')[-1]
                 MERGE (f)-[:IN_DUPLICATE_GROUP]->(g)
                 WITH f, split(k,'/')[1] AS kind
                 MATCH (d:LHDataset {name:kind})
                 MERGE (d)-[:HAS_FILE]->(f)""", id=i, files=files).consume()
        print("Groupe", i, ":", len(files), "fichiers", {k.split('/')[1] for k in files})
driver.close()
