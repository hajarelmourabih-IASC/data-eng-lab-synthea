"""Annotation LLM des colonnes des tables du lakehouse (LHLakeColumn).

Pour chaque colonne, le LLM recoit : la table, sa couche, son nombre de lignes,
la colonne, son type Iceberg, et la description de la table (deja annotee).
Il ecrit sur le noeud : llm_description, llm_sensitive, llm_model, llm_source.
Un CSV est ecrit pour la notation a la main.

Usage (Ollama et Neo4j demarres, NEO4J_PASSWORD defini) :
    uv run --with neo4j python scripts/annoter_colonnes_lakehouse.py 5    # essai sur 5 colonnes
    uv run --with neo4j python scripts/annoter_colonnes_lakehouse.py      # toutes
Le script ignore les colonnes deja annotees : on peut le relancer.
"""
import csv, json, os, sys, urllib.request
from neo4j import GraphDatabase

MODEL = "llama3.2:latest"
LIMIT = int(sys.argv[1]) if len(sys.argv) > 1 else 10000
CSV_OUT = "annotations_colonnes_lakehouse.csv"

driver = GraphDatabase.driver("bolt://localhost:7687",
                              auth=("neo4j", os.environ["NEO4J_PASSWORD"]))

SCHEMA = {"type": "object",
          "properties": {"description": {"type": "string"}, "sensible": {"type": "boolean"}},
          "required": ["description", "sensible"]}


def ask(prompt):
    body = json.dumps({"model": MODEL, "prompt": prompt, "format": SCHEMA, "stream": False,
                       "options": {"temperature": 0, "num_ctx": 1024}}).encode()
    req = urllib.request.Request("http://localhost:11434/api/generate", body,
                                 {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=600) as r:
        return json.loads(json.loads(r.read())["response"])


QUERY = """
MATCH (t:LHTable)-[:HAS_COLUMN]->(c:LHLakeColumn)
WHERE c.llm_description IS NULL
MATCH (t)-[:HAS_COLUMN]->(o:LHLakeColumn)
WITH t, c, collect(o.name) AS voisines
RETURN elementId(c) AS id, t.name AS tbl, t.layer AS layer, t.rows AS rows,
       voisines, c.name AS col, c.type AS typ
ORDER BY layer DESC, tbl, col LIMIT $n
"""

new_file = not os.path.exists(CSV_OUT)
with driver.session() as s, open(CSV_OUT, "a", newline="", encoding="utf-8-sig") as f:
    w = csv.writer(f, delimiter=";")
    if new_file:
        w.writerow(["table", "couche", "colonne", "type", "description",
                    "sensible", "correct (oui/partiel/non)"])
    rows = s.run(QUERY, n=LIMIT).data()
    for i, r in enumerate(rows, 1):
        voisines = ", ".join(v for v in r["voisines"][:20] if v != r["col"])
        prompt = f"""Tu documentes un data lakehouse de donnees de sante synthetiques.
Table: {r['tbl']} (couche {r['layer']}, {r['rows']} lignes)
Autres colonnes de la table: {voisines}
COLONNE A DECRIRE: {r['col']}
Type: {r['typ']}
Decris en une phrase courte ce que contient UNIQUEMENT la colonne {r['col']}, pas la table.
Indique si elle contient une donnee personnelle sensible (identifiant, nom, adresse, date de naissance...).
Utilise seulement les informations ci-dessus, n'invente rien.
Reponds en JSON."""
        try:
            a = ask(prompt)
            desc = str(a.get("description", "")).strip()
            sens = bool(a.get("sensible", False))
            if not desc:
                print(f"[{i}/{len(rows)}] {r['tbl']}.{r['col']} VIDE (ignore)", flush=True)
                continue
            s.run("""MATCH (c:LHLakeColumn) WHERE elementId(c)=$id
                     SET c.llm_description=$d, c.llm_sensitive=$s,
                         c.llm_model=$m, c.llm_source='hajar'""",
                  id=r["id"], d=desc, s=sens, m=MODEL).consume()
            w.writerow([r["tbl"], r["layer"], r["col"], r["typ"], desc,
                        "oui" if sens else "non", ""])
            f.flush()
            print(f"[{i}/{len(rows)}] {r['tbl']}.{r['col']} : {desc} (sensible={sens})", flush=True)
        except Exception as e:
            print(f"[{i}/{len(rows)}] {r['tbl']}.{r['col']} ERREUR : {e}", flush=True)
driver.close()
