"""Etape 1 : catalogue technique des fichiers Synthea.

Lit les CSV (datasets/synthea) avec DuckDB et produit :
  data/metadata/synthea_metadata.json
  data/metadata/synthea_metadata.csv

Aucune donnee patient n'est ecrite : seulement noms, types, comptages.
Les colonnes qui ressemblent a des cles etrangeres (PATIENT, ENCOUNTER,
PROVIDER...) sont listees dans "reference_hints" pour alimenter le graphe.
"""
import csv
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
CSV_DIR = Path(os.getenv("CSV_DIR", ROOT / "datasets/synthea"))
OUT_DIR = ROOT / "data" / "metadata"
OUT_DIR.mkdir(parents=True, exist_ok=True)

# colonne -> table referencee (indice pour les relations du graphe)
FK_HINTS = {
    "PATIENT": "patients",
    "ENCOUNTER": "encounters",
    "PROVIDER": "providers",
    "ORGANIZATION": "organizations",
    "PAYER": "payers",
    "PAYER_ID": "payers",
}


def q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


con = duckdb.connect()
catalog = []

files = sorted(CSV_DIR.glob("*.csv"))
if not files:
    raise SystemExit(f"Aucun CSV dans {CSV_DIR}")

for f in files:
    src = f"read_csv_auto('{f.as_posix()}', sample_size=100000, ignore_errors=true)"
    schema = con.execute(f"DESCRIBE SELECT * FROM {src}").fetchall()
    names = [r[0] for r in schema]
    types = [r[1] for r in schema]

    # une seule passe : nb de lignes + nb de valeurs non nulles par colonne
    exprs = ", ".join(f"count({q(n)})" for n in names)
    res = con.execute(f"SELECT count(*), {exprs} FROM {src}").fetchone()
    rows, non_null = res[0], res[1:]

    columns = []
    hints = []
    for n, t, nn in zip(names, types, non_null):
        missing = round(100 * (rows - nn) / rows, 2) if rows else 0.0
        columns.append({"name": n, "type": t, "missing_pct": missing})
        target = FK_HINTS.get(n.upper())
        if target and target != f.stem.lower():
            hints.append({"column": n, "references": target})

    st = f.stat()
    catalog.append({
        "file": f.name,
        "table": f.stem.lower(),
        "format": "csv",
        "category": "clinical" if f.stem.lower() != "dna" else "genomic",
        "path": f.as_posix(),
        "size_bytes": st.st_size,
        "modified": datetime.fromtimestamp(st.st_mtime, timezone.utc).isoformat(),
        "rows": rows,
        "n_columns": len(columns),
        "columns": columns,
        "reference_hints": hints,
    })
    print(f"  {f.name:28s} {rows:>10,} lignes  {len(columns):>3} colonnes")

(OUT_DIR / "synthea_metadata.json").write_text(
    json.dumps(catalog, indent=2, ensure_ascii=False), encoding="utf-8"
)

with open(OUT_DIR / "synthea_metadata.csv", "w", newline="", encoding="utf-8") as fh:
    w = csv.writer(fh)
    w.writerow(["file", "format", "size_bytes", "rows", "column", "type", "missing_pct"])
    for c in catalog:
        for col in c["columns"]:
            w.writerow([c["file"], c["format"], c["size_bytes"], c["rows"],
                        col["name"], col["type"], col["missing_pct"]])

print(f"\nTERMINE -> {OUT_DIR}")
