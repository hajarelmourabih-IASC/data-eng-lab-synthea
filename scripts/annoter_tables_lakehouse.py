"""Annotation LLM des tables du lakehouse (LHTable : Silver et Gold).

Pour chaque table, le LLM recoit : son nom, sa couche, son nombre de lignes,
ses colonnes avec leur type, et la source dont elle vient (DERIVED_FROM).
Il ecrit sur le noeud : llm_description, llm_keywords, llm_model, llm_source.
Un CSV est ecrit pour la notation a la main.

Usage (Ollama et Neo4j demarres, NEO4J_PASSWORD defini) :
    uv run --with neo4j python scripts/annoter_tables_lakehouse.py 3     # essai sur 3 tables
    uv run --with neo4j python scripts/annoter_tables_lakehouse.py       # toutes les tables
Le script ignore les tables deja annotees : on peut le relancer.
"""
import csv, json, os, sys, urllib.request
from neo4j import GraphDatabase

MODEL = "llama3.2:latest"
LIMIT = int(sys.argv[1]) if len(sys.argv) > 1 else 10000
MAX_COLS = 25  # num_ctx est petit : on limite la liste de colonnes dans le prompt
CSV_OUT = "annotations_tables_lakehouse.csv"

driver = GraphDatabase.driver("bolt://localhost:7687",
                              auth=("neo4j", os.environ["NEO4J_PASSWORD"]))

SCHEMA = {"type": "object",
          "properties": {"description": {"type": "string"},
                         "keywords": {"type": "array", "items": {"type": "string"}}},
          "required": ["description", "keywords"]}

# Reference tiree du code Spark : ce que chaque table Gold calcule vraiment.
# Sert de verite pour l'evaluation (colonne reference_code du CSV).
REFERENCE_GOLD = {
    "gold.patients_par_genre": "nombre de patients par genre (groupBy GENDER sur patients)",
    "gold.encounters_par_classe": "nombre de visites par classe (groupBy ENCOUNTERCLASS sur encounters)",
    "gold.top_conditions": "les 20 maladies les plus frequentes (groupBy DESCRIPTION sur conditions, limit 20)",
    "gold.fhir_par_type": "nombre de ressources FHIR par type (groupBy resource_type sur fhir_resources)",
    "gold.dicom_par_modalite": "nombre d'images DICOM par modalite (groupBy Modality sur dicom_metadata)",
    "gold.dna_par_gravite": "nombre de variations genetiques par gravite (groupBy CLINICAL_SIGNIFICANCE sur dna_variants)",
}


def ask(prompt):
    body = json.dumps({"model": MODEL, "prompt": prompt, "format": SCHEMA, "stream": False,
                       "options": {"temperature": 0, "num_ctx": 1024}}).encode()
    req = urllib.request.Request("http://localhost:11434/api/generate", body,
                                 {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=600) as r:
        return json.loads(json.loads(r.read())["response"])


QUERY = """
MATCH (t:LHTable) WHERE t.llm_description IS NULL
OPTIONAL MATCH (t)-[:HAS_COLUMN]->(c:LHLakeColumn)
WITH t, collect(DISTINCT {n: c.name, ty: c.type}) AS cols
OPTIONAL MATCH (t)-[:DERIVED_FROM]->(p)
RETURN elementId(t) AS id, t.name AS name, t.layer AS layer, t.rows AS rows,
       cols, collect(DISTINCT p.name) AS sources
ORDER BY layer DESC, name LIMIT $n
"""

new_file = not os.path.exists(CSV_OUT)
with driver.session() as s, open(CSV_OUT, "a", newline="", encoding="utf-8-sig") as f:
    w = csv.writer(f, delimiter=";")
    if new_file:
        w.writerow(["table", "couche", "description", "mots_cles",
                    "reference_code", "correct (oui/partiel/non)"])
    rows = s.run(QUERY, n=LIMIT).data()
    for i, r in enumerate(rows, 1):
        cols = [c for c in r["cols"] if c["n"]]
        cols_txt = ", ".join(f"{c['n']} ({c['ty']})" for c in cols[:MAX_COLS])
        if len(cols) > MAX_COLS:
            cols_txt += f", ... ({len(cols)} colonnes au total)"
        src = r["sources"]
        src_txt = ", ".join(src[:3]) + (f" et {len(src) - 3} autres" if len(src) > 3 else "")
        prompt = f"""Tu documentes un data lakehouse de donnees de sante synthetiques.
Table: {r['name']}
Couche: {r['layer']} (silver = donnees typees, gold = resume calcule)
Nombre de lignes: {r['rows']}
Colonnes: {cols_txt}
Table ou fichier source: {src_txt or 'inconnu'}
Decris en une ou deux phrases ce que contient cette table.
Donne 3 a 5 mots-cles. Utilise seulement les informations ci-dessus, n'invente rien.
Reponds en JSON."""
        try:
            a = ask(prompt)
            desc = str(a.get("description", "")).strip()
            kws = [str(k).strip() for k in a.get("keywords", []) if str(k).strip()]
            if not desc:
                print(f"[{i}/{len(rows)}] {r['name']} VIDE (ignore)", flush=True)
                continue
            s.run("""MATCH (t:LHTable) WHERE elementId(t)=$id
                     SET t.llm_description=$d, t.llm_keywords=$k,
                         t.llm_model=$m, t.llm_source='hajar'""",
                  id=r["id"], d=desc, k=kws, m=MODEL).consume()
            w.writerow([r["name"], r["layer"], desc, "; ".join(kws),
                        REFERENCE_GOLD.get(r["name"], ""), ""])
            f.flush()
            print(f"[{i}/{len(rows)}] {r['name']} : {desc}", flush=True)
        except Exception as e:
            print(f"[{i}/{len(rows)}] {r['name']} ERREUR : {e}", flush=True)
driver.close()
