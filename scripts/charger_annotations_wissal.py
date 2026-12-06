"""Charge les annotations de colonnes faites par Wissal (CSV) dans le graphe Neo4j.

Par defaut : ESSAI, rien n'est ecrit. Ajouter --appliquer pour ecrire.
Usage :
    export NEO4J_PASSWORD='...'            # jamais ecrit dans le code
    python scripts/charger_annotations_wissal.py                 # essai
    python scripts/charger_annotations_wissal.py --appliquer     # ecriture
"""
import csv, os, sys
from neo4j import GraphDatabase

FICHIER = "annotations_colonnes.csv"   # colonnes: jeu;colonne;description;sensible;correct
APPLIQUER = "--appliquer" in sys.argv

driver = GraphDatabase.driver("bolt://localhost:7687",
                              auth=("neo4j", os.environ["NEO4J_PASSWORD"]))

with open(FICHIER, newline="", encoding="utf-8-sig") as f:
    lignes = list(csv.DictReader(f, delimiter=";"))
print(f"{len(lignes)} lignes lues dans {FICHIER}")

trouvees = absentes = deja = 0
with driver.session() as s:
    for r in lignes:
        jeu, col = r["jeu"].strip(), r["colonne"].strip()
        desc = r["description"].strip()
        sens = r["sensible"].strip().lower() == "oui"
        # on cherche la colonne du graphe qui porte ce nom dans ce jeu
        res = s.run("""MATCH (d:LHDataset {name:$jeu})-[:HAS_COLUMN]->(c:LHColumn {name:$col})
                       RETURN elementId(c) AS id, c.llm_description AS dej""",
                    jeu=jeu, col=col).single()
        if res is None:
            absentes += 1
            print(f"  ABSENTE du graphe : {jeu}.{col}")
            continue
        if res["dej"]:
            deja += 1          # on n'ecrase jamais une annotation existante
            continue
        trouvees += 1
        if APPLIQUER:
            s.run("""MATCH (c) WHERE elementId(c)=$id
                     SET c.llm_description=$d, c.llm_sensitive=$s,
                         c.llm_model='llama3.2:latest', c.llm_source='wissal'""",
                  id=res["id"], d=desc, s=sens).consume()
driver.close()

mode = "ECRITES" if APPLIQUER else "A ECRIRE (essai)"
print(f"\nAnnotations {mode} : {trouvees}")
print(f"Deja annotees (ignorees) : {deja}")
print(f"Absentes du graphe       : {absentes}")
if not APPLIQUER:
    print("Rien n'a ete modifie. Relance avec --appliquer pour ecrire.")
