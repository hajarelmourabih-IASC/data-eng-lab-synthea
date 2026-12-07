import csv
from collections import Counter

FICHIERS = {"annotations_tables_lakehouse.csv": [-1],
            "echantillon_colonnes_notation.csv": [-1],
            "annotations_gold_v2.csv": [-2, -1]}
VALIDES = {"oui", "partiel", "non"}

for f, cols in FICHIERS.items():
    try:
        with open(f, newline="", encoding="utf-8-sig") as fh:
            rows = list(csv.reader(fh, delimiter=";"))
    except FileNotFoundError:
        print(f"{f} : introuvable")
        continue
    n = len(rows[0])
    corriges = 0
    for r in rows[1:]:
        r += [""] * (n - len(r))
        for c in cols:
            propre = r[c].strip().lower()
            if propre != r[c]:
                r[c], corriges = propre, corriges + 1
    if corriges:
        with open(f, "w", newline="", encoding="utf-8-sig") as fh:
            csv.writer(fh, delimiter=";").writerows(rows)
    print(f"== {f} : {len(rows) - 1} lignes, {corriges} note(s) nettoyee(s)")
    for c in cols:
        vals = [r[c] for r in rows[1:]]
        cnt = Counter(v if v in VALIDES else ("(vide)" if not v else "INVALIDE") for v in vals)
        print(f"   {rows[0][c]:34s} oui={cnt['oui']} partiel={cnt['partiel']} non={cnt['non']} "
              f"vides={cnt['(vide)']} invalides={cnt['INVALIDE']}")
