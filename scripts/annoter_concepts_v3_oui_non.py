import csv, json, os, sys, urllib.request
from collections import Counter
from neo4j import GraphDatabase

MODEL = "llama3.2:latest"
args = [a for a in sys.argv[1:] if not a.startswith("--")]
LIMIT = int(args[0]) if args else 100
WRITE_NEO4J = "--neo4j" in sys.argv

# Memes listes que la v2, avec une courte definition par element
DOMAINS = {
    "clinique": "soins, diagnostics, medicaments, vaccins, observations de patients",
    "administratif": "organisations, professionnels de sante, rencontres",
    "facturation": "couts, paiements, assureurs, remboursements",
    "imagerie": "images medicales",
    "genomique": "ADN, variants genetiques",
}
CONCEPTS = {
    "allergie": "allergies et intolerances",
    "diagnostic": "diagnostics et maladies d'un patient",
    "medicament": "medicaments prescrits ou administres",
    "vaccination": "vaccins et immunisations",
    "intervention": "actes et procedures medicales",
    "plan de soins": "plans de soins et equipes de soins",
    "observation": "mesures et resultats d'examens",
    "rencontre": "consultations, visites, hospitalisations",
    "facturation": "factures, couts, demandes de remboursement",
    "assurance": "assureurs et couverture des patients",
    "identite patient": "informations personnelles d'un patient",
    "professionnel de sante": "medecins et autres professionnels",
    "organisation": "hopitaux, cliniques, organismes",
    "imagerie medicale": "etudes d'imagerie, radiographies, DICOM",
    "genetique": "sequences ADN, genes, variants",
    "dispositif medical": "appareils et dispositifs medicaux",
    "fournitures": "fournitures et consommables medicaux",
}
SCHEMA = {"type": "object",
          "properties": {"reponse": {"type": "string", "enum": ["oui", "non"]}},
          "required": ["reponse"]}

driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))

def ask(prompt):
    body = json.dumps({"model": MODEL, "prompt": prompt, "format": SCHEMA, "stream": False,
                       "options": {"temperature": 0, "num_ctx": 1024}}).encode()
    req = urllib.request.Request("http://localhost:11434/api/generate", body, {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=600) as r:
        return json.loads(json.loads(r.read())["response"]).get("reponse") == "oui"

def question(name, cols, kind, label, definition):
    return f"""Jeu de donnees de sante synthetiques : {name}
Colonnes : {', '.join(cols[:20])}

Question : ce jeu de donnees releve-t-il du {kind} « {label} » ({definition}) ?
Reponds uniquement par oui ou non."""

cnt_c, cnt_d = Counter(), Counter()
with driver.session() as s, open("annotations_concepts_v3.csv", "w", newline="", encoding="utf-8-sig") as f:
    w = csv.writer(f, delimiter=";")
    w.writerow(["jeu", "domaine", "concepts", "domaine_correct (oui/non)", "concepts_corrects (oui/partiel/non)"])
    data = s.run("""MATCH (d:LHDataset)-[:HAS_COLUMN]->(c:LHColumn)
                    WITH d, collect(c.name) AS cols ORDER BY d.name LIMIT $n
                    RETURN d.name AS name, cols""", n=LIMIT).data()
    for i, d in enumerate(data, 1):
        try:
            doms = [k for k, v in DOMAINS.items() if ask(question(d["name"], d["cols"], "domaine", k, v))]
            cs = [k for k, v in CONCEPTS.items() if ask(question(d["name"], d["cols"], "concept", k, v))]
            cnt_d.update(doms); cnt_c.update(cs)
            if WRITE_NEO4J:
                s.run("""MATCH (d:LHDataset {name:$n})-[r:IN_DOMAIN|HAS_CONCEPT {source:'llm'}]->() DELETE r""",
                      n=d["name"]).consume()
                if doms:
                    s.run("""MATCH (d:LHDataset {name:$n})
                             UNWIND $ds AS dn
                             MERGE (dm:LHDomain {name:dn})
                             MERGE (d)-[:IN_DOMAIN {source:'llm', model:$m}]->(dm)""",
                          n=d["name"], ds=doms, m=MODEL).consume()
                if cs:
                    s.run("""MATCH (d:LHDataset {name:$n})
                             UNWIND $cs AS cn
                             MERGE (k:LHConcept {name:cn})
                             MERGE (d)-[:HAS_CONCEPT {source:'llm', model:$m}]->(k)""",
                          n=d["name"], cs=cs, m=MODEL).consume()
            w.writerow([d["name"], "; ".join(doms), "; ".join(cs), "", ""])
            f.flush()
            print(f"[{i}/{len(data)}] {d['name']} : {', '.join(doms)} | {', '.join(cs)}", flush=True)
        except Exception as e:
            print(f"[{i}/{len(data)}] {d['name']} ERREUR : {e}", flush=True)

print("\nJeux par domaine :", dict(cnt_d.most_common()))
print("Jeux par concept :", dict(cnt_c.most_common()))
print("Neo4j mis a jour :", WRITE_NEO4J)
driver.close()