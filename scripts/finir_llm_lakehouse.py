"""Fin de la partie LLM du lakehouse : trois commandes.

  gold         Relance les 6 tables Gold et leurs colonnes avec une instruction
               qui explique ce qu'est une table Gold (un resume avec des comptages).
               Les descriptions precedentes sont gardees dans llm_description_v1
               (tables et colonnes), les nouvelles vont dans llm_description.
               Ecrit annotations_gold_v2.csv pour comparer v1 et v2.
               Besoin de Neo4j, d'Ollama et de NEO4J_PASSWORD :
               uv run --with neo4j python scripts/finir_llm_lakehouse.py gold

  echantillon  Tire 30 colonnes au hasard (graine fixe 42, donc reproductible)
               dans annotations_colonnes_lakehouse.csv et ecrit
               echantillon_colonnes_notation.csv. Pas besoin de Neo4j :
               python scripts/finir_llm_lakehouse.py echantillon

  bilan        Lit tes notes (oui / partiel / non) dans les CSV et affiche les
               pourcentages. Pas besoin de Neo4j :
               python scripts/finir_llm_lakehouse.py bilan

La graine fixe rend l'echantillon reproductible. Les pourcentages du bilan ne
valent que pour l'echantillon note et pour UNE execution du modele.
"""
import csv, json, os, random, sys, urllib.request

MODEL = "llama3.2:latest"
CSV_COLONNES = "annotations_colonnes_lakehouse.csv"
CSV_TABLES = "annotations_tables_lakehouse.csv"
CSV_ECHANTILLON = "echantillon_colonnes_notation.csv"
CSV_GOLD = "annotations_gold_v2.csv"

# Ce que chaque table Gold calcule vraiment (lu dans le code Spark).
# Ce texte n'est JAMAIS donne au modele : il sert seulement a evaluer.
REFERENCE_GOLD = {
    "gold.patients_par_genre": "nombre de patients par genre (groupBy GENDER sur patients)",
    "gold.encounters_par_classe": "nombre de visites par classe (groupBy ENCOUNTERCLASS sur encounters)",
    "gold.top_conditions": "les 20 maladies les plus frequentes (groupBy DESCRIPTION sur conditions, limit 20)",
    "gold.fhir_par_type": "nombre de ressources FHIR par type (groupBy resource_type sur fhir_resources)",
    "gold.dicom_par_modalite": "nombre d'images DICOM par modalite (groupBy Modality sur dicom_metadata)",
    "gold.dna_par_gravite": "nombre de variations genetiques par gravite (groupBy CLINICAL_SIGNIFICANCE sur dna_variants)",
}

SCHEMA_TABLE = {"type": "object",
                "properties": {"description": {"type": "string"},
                               "keywords": {"type": "array", "items": {"type": "string"}}},
                "required": ["description", "keywords"]}
SCHEMA_COL = {"type": "object",
              "properties": {"description": {"type": "string"}, "sensible": {"type": "boolean"}},
              "required": ["description", "sensible"]}


def ask(prompt, schema):
    body = json.dumps({"model": MODEL, "prompt": prompt, "format": schema, "stream": False,
                       "options": {"temperature": 0, "num_ctx": 1024}}).encode()
    req = urllib.request.Request("http://localhost:11434/api/generate", body,
                                 {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=600) as r:
        return json.loads(json.loads(r.read())["response"])


# --------------------------------------------------------------------------- gold
def gold():
    from neo4j import GraphDatabase
    driver = GraphDatabase.driver("bolt://localhost:7687",
                                  auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
    new_file = not os.path.exists(CSV_GOLD)
    with driver.session() as s, open(CSV_GOLD, "a", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f, delimiter=";")
        if new_file:
            w.writerow(["table", "element", "description_v1", "description_v2",
                        "reference_code", "correct_v1", "correct_v2"])

        # ---- tables Gold
        tables = s.run("""
            MATCH (t:LHTable {layer:'gold'})
            OPTIONAL MATCH (t)-[:HAS_COLUMN]->(c:LHLakeColumn)
            WITH t, collect(c.name + ' (' + c.type + ')') AS cols
            OPTIONAL MATCH (t)-[:DERIVED_FROM]->(p)
            RETURN elementId(t) AS id, t.name AS name, t.rows AS rows, cols,
                   collect(DISTINCT p.name) AS sources,
                   t.llm_description AS old, t.llm_prompt_version AS ver
            ORDER BY name""").data()
        for i, r in enumerate(tables, 1):
            if r["ver"] == "v2":
                print(f"[table {i}/{len(tables)}] {r['name']} deja en v2 (ignoree)")
                continue
            prompt = f"""Tu documentes un data lakehouse de donnees de sante synthetiques.
Table: {r['name']} (couche gold)
Une table gold est un RESUME calcule : chaque ligne est un groupe (une categorie) avec un comptage.
Nombre de lignes: {r['rows']}
Colonnes: {', '.join(r['cols'])}
Table source: {', '.join(r['sources'][:3])}
Decris en une phrase ce que cette table compte et par quelle categorie.
Donne 3 a 5 mots-cles. Utilise seulement les informations ci-dessus, n'invente rien.
Reponds en JSON."""
            try:
                a = ask(prompt, SCHEMA_TABLE)
                desc = str(a.get("description", "")).strip()
                kws = [str(k).strip() for k in a.get("keywords", []) if str(k).strip()]
                if not desc:
                    print(f"[table {i}/{len(tables)}] {r['name']} VIDE (ignoree)")
                    continue
                s.run("""MATCH (t:LHTable) WHERE elementId(t)=$id
                         SET t.llm_description_v1 = coalesce(t.llm_description_v1, t.llm_description),
                             t.llm_keywords_v1 = coalesce(t.llm_keywords_v1, t.llm_keywords),
                             t.llm_description=$d, t.llm_keywords=$k,
                             t.llm_prompt_version='v2', t.llm_model=$m""",
                      id=r["id"], d=desc, k=kws, m=MODEL).consume()
                w.writerow([r["name"], "(table)", r["old"] or "", desc,
                            REFERENCE_GOLD.get(r["name"], ""), "", ""])
                f.flush()
                print(f"[table {i}/{len(tables)}] {r['name']} : {desc}", flush=True)
            except Exception as e:
                print(f"[table {i}/{len(tables)}] {r['name']} ERREUR : {e}", flush=True)

        # ---- colonnes des tables Gold
        cols = s.run("""
            MATCH (t:LHTable {layer:'gold'})-[:HAS_COLUMN]->(c:LHLakeColumn)
            MATCH (t)-[:HAS_COLUMN]->(o:LHLakeColumn)
            WITH t, c, collect(o.name) AS voisines
            RETURN elementId(c) AS id, t.name AS tbl, c.name AS col, c.type AS typ,
                   voisines, c.llm_description AS old, c.llm_prompt_version AS ver
            ORDER BY tbl, col""").data()
        for i, r in enumerate(cols, 1):
            if r["ver"] == "v2":
                print(f"[colonne {i}/{len(cols)}] {r['tbl']}.{r['col']} deja en v2 (ignoree)")
                continue
            voisines = ", ".join(v for v in r["voisines"] if v != r["col"])
            prompt = f"""Tu documentes un data lakehouse de donnees de sante synthetiques.
Table gold: {r['tbl']}. C'est un RESUME : chaque ligne est une categorie avec un comptage.
Autres colonnes de la table: {voisines}
COLONNE A DECRIRE: {r['col']}
Type: {r['typ']}
Si le nom de la colonne est nb ou commence par nb, c'est un comptage de lignes, pas un identifiant.
Decris en une phrase courte ce que contient UNIQUEMENT la colonne {r['col']}, pas la table.
Indique si elle contient une donnee personnelle sensible.
Utilise seulement les informations ci-dessus, n'invente rien.
Reponds en JSON."""
            try:
                a = ask(prompt, SCHEMA_COL)
                desc = str(a.get("description", "")).strip()
                sens = bool(a.get("sensible", False))
                if not desc:
                    print(f"[colonne {i}/{len(cols)}] {r['tbl']}.{r['col']} VIDE (ignoree)")
                    continue
                s.run("""MATCH (c:LHLakeColumn) WHERE elementId(c)=$id
                         SET c.llm_description_v1 = coalesce(c.llm_description_v1, c.llm_description),
                             c.llm_description=$d, c.llm_sensitive=$s,
                             c.llm_prompt_version='v2', c.llm_model=$m""",
                      id=r["id"], d=desc, s=sens, m=MODEL).consume()
                w.writerow([r["tbl"], r["col"], r["old"] or "", desc, "", "", ""])
                f.flush()
                print(f"[colonne {i}/{len(cols)}] {r['tbl']}.{r['col']} : {desc}", flush=True)
            except Exception as e:
                print(f"[colonne {i}/{len(cols)}] {r['tbl']}.{r['col']} ERREUR : {e}", flush=True)
    driver.close()
    print(f"\nTermine. Note correct_v1 et correct_v2 (oui/partiel/non) dans {CSV_GOLD}.")


# ---------------------------------------------------------------------- echantillon
def echantillon():
    if not os.path.exists(CSV_COLONNES):
        sys.exit(f"{CSV_COLONNES} introuvable : lance d'abord annoter_colonnes_lakehouse.py")
    with open(CSV_COLONNES, newline="", encoding="utf-8-sig") as f:
        lignes = list(csv.reader(f, delimiter=";"))
    entete, data = lignes[0], lignes[1:]
    tirage = random.Random(42).sample(data, min(30, len(data)))
    tirage.sort(key=lambda r: (r[0], r[2]))
    with open(CSV_ECHANTILLON, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f, delimiter=";")
        w.writerow(entete)
        w.writerows(tirage)
    print(f"{len(tirage)} colonnes tirees sur {len(data)} -> {CSV_ECHANTILLON}")
    print("Note la derniere colonne (oui / partiel / non), puis lance : bilan")


# --------------------------------------------------------------------------- bilan
def _stats(nom, notes):
    valides = [n.strip().lower() for n in notes if n.strip().lower() in ("oui", "partiel", "non")]
    n = len(valides)
    if n == 0:
        print(f"{nom:<40} aucune note")
        return
    o, p, x = (valides.count(k) for k in ("oui", "partiel", "non"))
    print(f"{nom:<40} notees={n:>3}  oui={o} ({100*o/n:.0f}%)  "
          f"partiel={p} ({100*p/n:.0f}%)  non={x} ({100*x/n:.0f}%)")


def _lire(chemin):
    if not os.path.exists(chemin):
        return None
    with open(chemin, newline="", encoding="utf-8-sig") as f:
        return list(csv.reader(f, delimiter=";"))


def bilan():
    print("Les pourcentages valent pour les elements notes, une seule execution, llama3.2.\n")
    t = _lire(CSV_TABLES)
    if t:
        data = t[1:]
        _stats("Tables lakehouse (29)", [r[-1] for r in data if r])
        _stats("  dont silver", [r[-1] for r in data if r and r[1] == "silver"])
        _stats("  dont gold (description v1)", [r[-1] for r in data if r and r[1] == "gold"])
    e = _lire(CSV_ECHANTILLON)
    if e:
        _stats("Colonnes lakehouse (echantillon)", [r[-1] for r in e[1:] if r])
    g = _lire(CSV_GOLD)
    if g:
        data = g[1:]
        _stats("Gold v1 (tables + colonnes)", [r[5] for r in data if len(r) > 6])
        _stats("Gold v2 (tables + colonnes)", [r[6] for r in data if len(r) > 6])
        _stats("  Gold v1, tables seules", [r[5] for r in data if len(r) > 6 and r[1] == "(table)"])
        _stats("  Gold v2, tables seules", [r[6] for r in data if len(r) > 6 and r[1] == "(table)"])


if __name__ == "__main__":
    commande = sys.argv[1] if len(sys.argv) > 1 else ""
    if commande == "gold":
        gold()
    elif commande == "echantillon":
        echantillon()
    elif commande == "bilan":
        bilan()
    else:
        sys.exit("Usage : finir_llm_lakehouse.py gold | echantillon | bilan")
