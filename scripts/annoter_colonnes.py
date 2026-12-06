import csv, json, os, sys, urllib.request
from neo4j import GraphDatabase

MODEL = "llama3.2:latest"
LIMIT = int(sys.argv[1]) if len(sys.argv) > 1 else 10000
driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
SCHEMA = {"type": "object",
          "properties": {"description": {"type": "string"}, "sensible": {"type": "boolean"}},
          "required": ["description", "sensible"]}

def ask(prompt):
    body = json.dumps({"model": MODEL, "prompt": prompt, "format": SCHEMA, "stream": False,
                       "options": {"temperature": 0, "num_ctx": 1024}}).encode()
    req = urllib.request.Request("http://localhost:11434/api/generate", body, {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=600) as r:
        return json.loads(json.loads(r.read())["response"])

new_file = not os.path.exists("annotations_colonnes.csv")
with driver.session() as s, open("annotations_colonnes.csv", "a", newline="", encoding="utf-8-sig") as f:
    w = csv.writer(f, delimiter=";")
    if new_file:
        w.writerow(["jeu", "colonne", "description", "sensible", "correct (oui/partiel/non)"])
    rows = s.run("""MATCH (d:LHDataset)-[:HAS_COLUMN]->(c:LHColumn)
                    WHERE c.llm_description IS NULL
                    RETURN d.name AS ds, c.name AS col, elementId(c) AS id
                    ORDER BY ds, col LIMIT $n""", n=LIMIT).data()
    for i, r in enumerate(rows, 1):
        prompt = f"""Tu documentes un data lakehouse de donnees de sante synthetiques.
Jeu de donnees: {r['ds']}
Colonne: {r['col']}
Decris en une phrase courte ce que contient cette colonne.
Indique si elle contient une donnee personnelle sensible (identifiant, nom, adresse, date de naissance...).
Reponds en JSON."""
        try:
            a = ask(prompt)
            desc = str(a.get("description", "")).strip()
            sens = bool(a.get("sensible", False))
            if not desc:
                print(f"[{i}/{len(rows)}] {r['ds']}.{r['col']} VIDE (ignore)", flush=True)
                continue
            s.run("""MATCH (c) WHERE elementId(c)=$id
                     SET c.llm_description=$d, c.llm_sensitive=$s, c.llm_model=$m""",
                  id=r["id"], d=desc, s=sens, m=MODEL).consume()
            w.writerow([r["ds"], r["col"], desc, "oui" if sens else "non", ""])
            f.flush()
            print(f"[{i}/{len(rows)}] {r['ds']}.{r['col']} : {desc} (sensible={sens})", flush=True)
        except Exception as e:
            print(f"[{i}/{len(rows)}] {r['ds']}.{r['col']} ERREUR : {e}", flush=True)
driver.close()
