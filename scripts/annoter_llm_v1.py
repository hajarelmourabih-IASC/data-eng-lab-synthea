import csv, json, os, sys, urllib.request
from neo4j import GraphDatabase

MODEL = "llama3.2:latest"
LIMIT = int(sys.argv[1]) if len(sys.argv) > 1 else 100
driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))

EXAMPLE = ('{"description": "Liste des medicaments prescrits aux patients lors de leurs consultations.", '
           '"mots_cles": ["medicaments", "prescription", "patients"], "colonnes_sensibles": ["PATIENT"]}')

def ask(prompt):
    body = json.dumps({"model": MODEL, "prompt": prompt, "format": "json", "stream": False,
                       "options": {"temperature": 0, "num_ctx": 1024}}).encode()
    req = urllib.request.Request("http://localhost:11434/api/generate", body, {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=600) as r:
        return json.loads(json.loads(r.read())["response"])

with driver.session() as s:
    data = s.run("""MATCH (d:LHDataset)-[:HAS_COLUMN]->(c:LHColumn)
                    WITH d, collect(c.name) AS cols ORDER BY d.name LIMIT $n
                    OPTIONAL MATCH (d)-[:DISCOVERED_REFERENCE]->(t)
                    RETURN d.name AS name, cols, collect(DISTINCT t.name) AS links""", n=LIMIT).data()
    out = []
    for i, d in enumerate(data, 1):
        prompt = f"""Tu documentes un data lakehouse de donnees de sante synthetiques.
Jeu de donnees: {d['name']}
Colonnes: {', '.join(d['cols'])}
Liens verifies vers: {', '.join(d['links']) or 'aucun'}

Reponds uniquement avec un objet JSON de cette forme (exemple pour un autre jeu de donnees) :
{EXAMPLE}

Maintenant, reponds pour {d['name']} avec le meme format."""
        try:
            a = ask(prompt)
            desc = str(a.get("description", "")).strip()
            if not desc:
                a = ask(prompt)
                desc = str(a.get("description", "")).strip()
            kw = [str(x) for x in a.get("mots_cles", [])]
            raw = [str(x) for x in a.get("colonnes_sensibles", [])]
            sens = [x for x in raw if x in d["cols"]]
            if not desc:
                print(f"[{i}/{len(data)}] {d['name']} VIDE (ignore)", flush=True)
                continue
            s.run("""MATCH (d:LHDataset {name:$n})
                     SET d.llm_description=$desc, d.llm_keywords=$kw, d.llm_sensitive=$sens, d.llm_model=$m""",
                  n=d["name"], desc=desc, kw=kw, sens=sens, m=MODEL).consume()
            out.append([d["name"], desc, "; ".join(kw), "; ".join(sens), len(raw) - len(sens), ""])
            print(f"[{i}/{len(data)}] {d['name']} : {desc}", flush=True)
        except Exception as e:
            print(f"[{i}/{len(data)}] {d['name']} ERREUR : {e}", flush=True)

with open("annotations_llm.csv", "w", newline="", encoding="utf-8-sig") as f:
    w = csv.writer(f, delimiter=";")
    w.writerow(["jeu", "description", "mots_cles", "sensibles", "colonnes_inventees", "correct (oui/non)"])
    w.writerows(out)
driver.close()
