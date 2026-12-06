import csv, json, os, sys, urllib.request
from neo4j import GraphDatabase

MODEL = "llama3.2:latest"
LIMIT = int(sys.argv[1]) if len(sys.argv) > 1 else 100
DOMAINS = ["clinique", "administratif", "facturation", "imagerie", "genomique"]
CONCEPTS = ["allergie", "diagnostic", "medicament", "vaccination", "intervention", "plan de soins",
            "observation", "rencontre", "facturation", "assurance", "identite patient",
            "professionnel de sante", "organisation", "imagerie medicale", "genetique",
            "dispositif medical", "fournitures"]
driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
SCHEMA = {"type": "object",
          "properties": {"domaine": {"type": "string", "enum": DOMAINS},
                         "concepts": {"type": "array", "items": {"type": "string", "enum": CONCEPTS},
                                      "minItems": 1, "maxItems": 3}},
          "required": ["domaine", "concepts"]}

def ask(prompt):
    body = json.dumps({"model": MODEL, "prompt": prompt, "format": SCHEMA, "stream": False,
                       "options": {"temperature": 0, "num_ctx": 1024}}).encode()
    req = urllib.request.Request("http://localhost:11434/api/generate", body, {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=600) as r:
        return json.loads(json.loads(r.read())["response"])

with driver.session() as s, open("annotations_concepts_v2.csv", "w", newline="", encoding="utf-8-sig") as f:
    w = csv.writer(f, delimiter=";")
    w.writerow(["jeu", "domaine", "concepts", "domaine_correct (oui/non)", "concepts_corrects (oui/partiel/non)"])
    data = s.run("""MATCH (d:LHDataset)-[:HAS_COLUMN]->(c:LHColumn)
                    WITH d, collect(c.name) AS cols ORDER BY d.name LIMIT $n
                    RETURN d.name AS name, cols""", n=LIMIT).data()
    for i, d in enumerate(data, 1):
        prompt = f"""Tu classes un jeu de donnees de sante synthetiques.
Jeu de donnees: {d['name']}
Colonnes: {', '.join(d['cols'][:20])}

Domaines : clinique (soins, diagnostics, medicaments, vaccins, observations), administratif (organisations, professionnels, rencontres), facturation (couts, paiements, assureurs), imagerie (images medicales), genomique (ADN, variants).
Choisis le domaine et 1 a 3 concepts de la liste fournie qui decrivent ce que contient ce jeu.
Reponds en JSON."""
        try:
            a = ask(prompt)
            dom = a.get("domaine")
            cs = sorted({c for c in a.get("concepts", []) if c in CONCEPTS})
            if dom not in DOMAINS or not cs:
                print(f"[{i}/{len(data)}] {d['name']} VIDE (ignore)", flush=True)
                continue
            s.run("""MATCH (d:LHDataset {name:$n})-[r:IN_DOMAIN|HAS_CONCEPT {source:'llm'}]->() DELETE r""",
                  n=d["name"]).consume()
            s.run("""MATCH (d:LHDataset {name:$n}) SET d.llm_domain=$dom
                     MERGE (dm:LHDomain {name:$dom})
                     MERGE (d)-[:IN_DOMAIN {source:'llm', model:$m}]->(dm)""",
                  n=d["name"], dom=dom, m=MODEL).consume()
            s.run("""MATCH (d:LHDataset {name:$n})
                     UNWIND $cs AS cn
                     MERGE (k:LHConcept {name:cn})
                     MERGE (d)-[:HAS_CONCEPT {source:'llm', model:$m}]->(k)""",
                  n=d["name"], cs=cs, m=MODEL).consume()
            w.writerow([d["name"], dom, "; ".join(cs), "", ""])
            f.flush()
            print(f"[{i}/{len(data)}] {d['name']} : {dom} | {', '.join(cs)}", flush=True)
        except Exception as e:
            print(f"[{i}/{len(data)}] {d['name']} ERREUR : {e}", flush=True)
driver.close()
