import csv, os
from collections import OrderedDict
from neo4j import GraphDatabase

driver = GraphDatabase.driver(os.getenv("NEO4J_URI", "bolt://localhost:7687"),
                              auth=(os.getenv("NEO4J_USER", "neo4j"), os.environ["NEO4J_PASSWORD"]))
rows = [r for r in csv.DictReader(open("schemas_lakehouse.csv", encoding="utf-8"))
        if not r["table"].startswith("demo.")]
tables = OrderedDict()
for r in rows:
    tables.setdefault(r["table"], []).append({"name": r["colonne"], "type": r["type"]})

GOLD_FROM = {
    "gold.patients_par_genre": "synthea.patients",
    "gold.encounters_par_classe": "synthea.encounters",
    "gold.top_conditions": "synthea.conditions",
    "gold.fhir_par_type": "synthea.fhir_resources",
    "gold.dicom_par_modalite": "synthea.dicom_metadata",
    "gold.dna_par_gravite": "synthea.dna_variants",
}


def raw_source(table):
    n = table.split(".", 1)[1]
    if n == "fhir_resources":
        return ("prefix", "fhir/")
    if n.startswith("fhir_"):
        return ("name", "fhir/" + n[5:].capitalize())
    if n == "dna_variants":
        return ("name", "dna")
    if n == "dicom_metadata":
        return ("name", "dicom")
    return ("name", n + ".csv")


with driver.session() as s:
    for t, cols in tables.items():
        schema, n = t.split(".", 1)
        layer = "gold" if schema == "gold" else "silver"
        s.run("MERGE (t:LHTable {name:$t}) SET t.layer=$layer, t.n_columns=$nc, "
              "t.path='s3a://lakehouse/lake/warehouse/' + $schema + '/' + $n",
              t=t, layer=layer, nc=len(cols), schema=schema, n=n)
        s.run("MATCH (t:LHTable {name:$t}) UNWIND $cols AS c "
              "MERGE (k:LHLakeColumn {id:$t + '.' + c.name}) SET k.name=c.name, k.type=c.type "
              "MERGE (t)-[:HAS_COLUMN]->(k)", t=t, cols=cols)
        if layer == "silver":
            kind, val = raw_source(t)
            cond = "d.name = $v" if kind == "name" else "d.name STARTS WITH $v"
            s.run(f"MATCH (t:LHTable {{name:$t}}), (d:LHDataset) WHERE {cond} "
                  "MERGE (t)-[:DERIVED_FROM]->(d)", t=t, v=val)
    for g, src in GOLD_FROM.items():
        s.run("MATCH (g:LHTable {name:$g}), (x:LHTable {name:$x}) MERGE (g)-[:DERIVED_FROM]->(x)", g=g, x=src)

    print("== CONTROLE")
    print("tables   :", s.run("MATCH (t:LHTable) RETURN count(t) AS n").single()["n"], "(attendu 29)")
    print("silver/gold :", [tuple(r.values()) for r in s.run("MATCH (t:LHTable) RETURN t.layer, count(*) ORDER BY t.layer")])
    print("colonnes :", s.run("MATCH (k:LHLakeColumn) RETURN count(k) AS n").single()["n"], "(attendu 239)")
    print("liens DERIVED_FROM :", s.run("MATCH (:LHTable)-[r:DERIVED_FROM]->() RETURN count(r) AS n").single()["n"], "(attendu 48)")
    sans = [r["n"] for r in s.run("MATCH (t:LHTable {layer:'silver'}) WHERE NOT (t)-[:DERIVED_FROM]->() RETURN t.name AS n")]
    print("silver sans lien vers le brut :", sans or "aucune")
driver.close()
