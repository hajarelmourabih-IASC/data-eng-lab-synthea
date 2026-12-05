import csv, os, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
V1, V2, EVAL = ROOT / "annotations_llm_v1.csv", ROOT / "annotations_llm.csv", ROOT / "annotations_eval.csv"
mode = sys.argv[1] if len(sys.argv) > 1 else ""


def read(path):
    with open(path, encoding="utf-8-sig", newline="") as f:
        return {r["jeu"]: r for r in csv.DictReader(f, delimiter=";")}


def norm(v):
    return {"oui": "oui", "o": "oui", "1": "oui", "non": "non", "n": "non", "0": "non",
            "partiel": "partiel", "p": "partiel"}.get((v or "").strip().lower())


if mode == "export":
    from neo4j import GraphDatabase
    d1, d2 = read(V1), read(V2)
    driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
    with driver.session() as s:
        cols = {r["name"]: r["cols"] for r in s.run(
            "MATCH (d:LHDataset)-[:HAS_COLUMN]->(c:LHColumn) RETURN d.name AS name, collect(c.name) AS cols")}
    driver.close()
    with open(EVAL, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f, delimiter=";")
        w.writerow(["jeu", "colonnes", "desc_v1", "desc_v2", "v1_correct", "v2_correct"])
        for name in sorted(set(d1) | set(d2)):
            c = cols.get(name, [])
            w.writerow([name, ", ".join(c[:15]) + (" ..." if len(c) > 15 else ""),
                        d1.get(name, {}).get("description", ""), d2.get(name, {}).get("description", ""), "", ""])
    print(f"{len(set(d1) | set(d2))} lignes -> {EVAL}\nRemplis v1_correct et v2_correct avec : oui / non / partiel")
elif mode == "score":
    rows = list(csv.DictReader(open(EVAL, encoding="utf-8-sig", newline=""), delimiter=";"))
    n = len(rows)
    print(f"{n} jeux de donnees\n")
    for tag, label in (("v1", "exemple medical"), ("v2", "exemple boutique")):
        vals = [norm(r[f"{tag}_correct"]) for r in rows]
        done = [v for v in vals if v]
        if len(done) < n:
            print(f"[{tag}] ATTENTION : {n - len(done)} ligne(s) non notee(s) ou valeur inconnue")
        o, p, nn = (done.count(x) for x in ("oui", "partiel", "non"))
        print(f"[{tag}] {label} : oui={o} partiel={p} non={nn} sur {len(done)} notes -> taux de oui {100*o/max(len(done),1):.0f} % "
              f"(oui + partiel : {100*(o+p)/max(len(done),1):.0f} %)")
    cons = sum("consultation" in r["desc_v1"].lower() for r in rows)
    cat = sum(r["desc_v2"].startswith("Catalogue") for r in rows)
    print(f"\nBiais de formulation : v1 contient 'consultation' dans {cons}/{n} descriptions ; "
          f"v2 commence par 'Catalogue' dans {cat}/{n}.")
else:
    sys.exit("usage : evaluer_llm.py export|score")
