import csv, json, os, sys, urllib.request
from neo4j import GraphDatabase

MODEL = "llama3.2:latest"
LIMIT = int(sys.argv[1]) if len(sys.argv) > 1 else 100
DOMAINS = ["clinique", "administratif", "facturation", "imagerie", "genomique", "referentiel"]
GENERIC = {"patient", "patients", "santé", "sante", "donnée", "donnee", "données", "donnees",
           "code", "id", "date", "start", "stop"}
driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
SCHEMA = {"type": "object",
          "properties": {"domaine": {"type": "string", "enum": DOMAINS},
                         "concepts": {"type": "array", "items": {"type": "string"}, "minItems": 2, "maxItems": 4}},
          "required": ["domaine", "concepts"]}

def ask(prompt):
    body = json.dumps({"model": MODEL, "prompt": prompt, "format": SCHEMA, "stream": False,
                       "options": {"temperature": 0, "num_ctx": 1024}}).encode()
    req = urllib.request.Request("http://localhost:11434/api/generate", body, {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=600) as r:
        return json.loads(json.loads(r.read())["response"])

def norm(x):
    return " ".join(str(x).strip().lower().split())

with driver.session() as s, open("annotations_concepts.csv", "w", newline="", encoding="utf-8-sig") as f:
    w = csv.writer(f, delimiter=";")
    w.writerow(["jeu", "domaine", "concepts", "correct (oui/partiel/non)"])
    data = s.run("""MATCH (d:LHDataset)-[:HAS_COLUMN]->(c:LHColumn)
                    WITH d, collect(c.name) AS cols ORDER BY d.name LIMIT $n
                    RETURN d.name AS name, d.llm_description AS descr, cols""", n=LIMIT).data()
    for i, d in enumerate(data, 1):
        prompt = f"""Tu classes des jeux de donnees de sante synthetiques dans un graphe de metadonnees.
Jeu de donnees: {d['name']}
Description: {d['descr'] or 'aucune'}
Colonnes: {', '.join(d['cols'][:30])}

Domaines possibles :
- clinique : soins, diagnostics, allergies, medicaments, vaccins, observations, interventions
- administratif : organisations, professionnels de sante, rendez-vous, couverture de l'assureur
- facturation : couts, paiements, remboursements, assureurs
- imagerie : images medicales
- genomique : ADN, variants genetiques
- referentiel : liste de reference ou ressource technique

Choisis le domaine qui decrit le mieux ce jeu.
Donne 2 a 4 concepts metier precis (sujet medical ou administratif, au singulier, en francais).
N'utilise pas un nom de colonne comme concept. N'utilise pas de mot trop general comme patient ou sante.
Reponds en JSON."""
        try:
            a = ask(prompt)
            dom = a.get("domaine")
            concepts = sorted({norm(x) for x in a.get("concepts", []) if norm(x) and norm(x) not in GENERIC})
            if dom not in DOMAINS or not concepts:
                print(f"[{i}/{len(data)}] {d['name']} VIDE (ignore)", flush=True)
                continue
            s.run("""MATCH (d:LHDataset {name:$n})
                     MERGE (dom:Domain {name:$dom}) SET dom.llm_model=$m
                     MERGE (d)-[:IN_DOMAIN]->(dom)
                     WITH d
                     UNWIND $cs AS cn
                     MERGE (c:Concept {name:cn}) SET c.llm_model=$m
                     MERGE (d)-[:HAS_CONCEPT]->(c)""",
                  n=d["name"], dom=dom, cs=concepts, m=MODEL).consume()
            w.writerow([d["name"], dom, "; ".join(concepts), ""])
            f.flush()
            print(f"[{i}/{len(data)}] {d['name']} : {dom} | {', '.join(concepts)}", flush=True)
        except Exception as e:
            print(f"[{i}/{len(data)}] {d['name']} ERREUR : {e}", flush=True)
driver.close()
