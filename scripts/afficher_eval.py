import csv
for r in csv.DictReader(open("annotations_eval.csv", encoding="utf-8-sig"), delimiter=";"):
    print(r["jeu"], "|", r["colonnes"][:90], "| V1:", r["desc_v1"], "| V2:", r["desc_v2"])
