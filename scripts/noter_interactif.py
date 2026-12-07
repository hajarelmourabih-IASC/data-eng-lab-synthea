import csv, os, sys

CSV_COLONNES = "annotations_colonnes_lakehouse.csv"
FICHIERS = {"tables": "annotations_tables_lakehouse.csv",
            "echantillon": "echantillon_colonnes_notation.csv",
            "gold": "annotations_gold_v2.csv"}
CHOIX = {"o": "oui", "p": "partiel", "n": "non"}


def lire(chemin):
    with open(chemin, newline="", encoding="utf-8-sig") as f:
        return list(csv.reader(f, delimiter=";"))


def ecrire(chemin, lignes):
    tmp = chemin + ".tmp"
    with open(tmp, "w", newline="", encoding="utf-8-sig") as f:
        csv.writer(f, delimiter=";").writerows(lignes)
    os.replace(tmp, chemin)


def colonnes_par_table():
    res = {}
    if os.path.exists(CSV_COLONNES):
        for r in lire(CSV_COLONNES)[1:]:
            if len(r) >= 3:
                res.setdefault(r[0], []).append(r[2])
    return res


def demander(invite):
    while True:
        rep = input(invite).strip().lower()
        if rep in CHOIX or rep in ("s", "q"):
            return rep
        print("  Tape o, p, n, s ou q.")


def completer(ligne, n):
    return ligne + [""] * (n - len(ligne))


def noter(mode):
    chemin = FICHIERS[mode]
    if not os.path.exists(chemin):
        sys.exit(f"{chemin} introuvable (lance d'abord les scripts d'annotation).")
    lignes = lire(chemin)
    entete = lignes[0]
    n = len(entete)
    voisines = colonnes_par_table()
    cols_notes = [n - 2, n - 1] if mode == "gold" else [n - 1]
    a_faire = [i for i in range(1, len(lignes))
               if any(not completer(lignes[i], n)[c].strip() for c in cols_notes)]
    total = len(lignes) - 1
    print(f"{total - len(a_faire)}/{total} deja notes. Il reste {len(a_faire)} a noter.\n")

    for k, i in enumerate(a_faire, 1):
        lignes[i] = completer(lignes[i], n)
        r = lignes[i]
        print("=" * 70)
        print(f"[{k}/{len(a_faire)}]")
        if mode == "tables":
            print(f"TABLE : {r[0]}  (couche {r[1]})")
            print(f"Colonnes : {', '.join(voisines.get(r[0], ['?']))}")
            print(f"Description : {r[2]}")
            print(f"Mots-cles   : {r[3]}")
            if r[4]:
                print(f"REFERENCE (code Spark) : {r[4]}")
        elif mode == "echantillon":
            print(f"COLONNE : {r[0]}.{r[2]}  (type {r[3]}, couche {r[1]})")
            print(f"Autres colonnes de la table : {', '.join(voisines.get(r[0], ['?']))}")
            print(f"Description : {r[4]}")
            print(f"Sensible selon le LLM : {r[5]}")
        else:
            print(f"GOLD : {r[0]}  element : {r[1]}")
            if r[4]:
                print(f"REFERENCE (code Spark) : {r[4]}")
            print(f"v1 : {r[2]}")
            print(f"v2 : {r[3]}")
        for c in cols_notes:
            if r[c].strip():
                continue
            rep = demander(f"  Note pour '{entete[c]}' (o/p/n/s/q) : ")
            if rep == "q":
                print("Arret. Tes notes sont enregistrees.")
                return
            if rep in CHOIX:
                r[c] = CHOIX[rep]
                ecrire(chemin, lignes)
    print("\nTout est note pour ce fichier.")


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else ""
    if mode not in FICHIERS:
        sys.exit("Usage : noter_interactif.py tables | echantillon | gold")
    try:
        noter(mode)
    except KeyboardInterrupt:
        print("\nArret. Tes notes sont enregistrees.")
