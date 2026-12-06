import csv, json, os, sys, urllib.request
from neo4j import GraphDatabase

MODEL = "llama3.2:latest"
DS = sys.argv[1] if len(sys.argv) > 1 else "patients.csv"
REF = {"SSN","DRIVERS","PASSPORT","FIRST","LAST","MAIDEN","ADDRESS","BIRTHDATE","CITY","STATE",
       "COUNTY","ZIP","LAT","LON","BIRTHPLACE","RACE","ETHNICITY","GENDER","MARITAL","DEATHDATE"}
driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
SCHEMA = {"type": "object",
          "properties": {"raisonnement": {"type": "string"}, "sensible": {"type": "boolean"}},
          "required": ["raisonnement", "sensible"]}

def ask(prompt):
    body = json.dumps({"model": MODEL, "prompt": prompt, "format": SCHEMA, "stream": False,
                       "options": {"temperature": 0, "num_ctx": 1024}}).encode()
    req = urllib.request.Request("http://localhost:11434/api/generate", body, {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=600) as r:
        return json.loads(json.loads(r.read())["response"])

with driver.session() as s:
    cols = [r["n"] for r in s.run("""MATCH (d:LHDataset {name:$ds})-[:HAS_COLUMN]->(c:LHColumn)
                                     RETURN c.name AS n ORDER BY n""", ds=DS)]
    res = {}
    with open("annotations_ctx.csv", "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f, delimiter=";")
        w.writerow(["jeu", "colonne", "sensible_ctx", "raisonnement"])
        for i, c in enumerate(cols, 1):
            prompt = f"""Tu documentes un data lakehouse de donnees de sante synthetiques.
Jeu de donnees: {DS}
Toutes les colonnes de ce jeu: {', '.join(cols)}
Colonne a juger: {c}
Cette colonne, prise dans le contexte des autres, permet-elle d'identifier ou de caracteriser une personne
(identifiant, nom, adresse, date, lieu, origine, etat civil...)? Explique en une phrase puis reponds en JSON."""
            try:
                a = ask(prompt)
                sens = bool(a.get("sensible", False))
                res[c] = sens
                s.run("""MATCH (d:LHDataset {name:$ds})-[:HAS_COLUMN]->(c:LHColumn {name:$n})
                         SET c.llm_sensitive_ctx=$s""", ds=DS, n=c, s=sens).consume()
                w.writerow([DS, c, "oui" if sens else "non", str(a.get("raisonnement", "")).strip()])
                f.flush()
                print(f"[{i}/{len(cols)}] {c} : sensible={sens}", flush=True)
            except Exception as e:
                print(f"[{i}/{len(cols)}] {c} ERREUR : {e}", flush=True)
    if DS == "patients.csv":
        marq = {c for c, v in res.items() if v}
        ok = len(marq & REF)
        print(f"Marquees: {len(marq)} | justes: {ok} | precision: {ok/max(len(marq),1):.0%} | rappel: {ok/len(REF):.0%}")
driver.close()
