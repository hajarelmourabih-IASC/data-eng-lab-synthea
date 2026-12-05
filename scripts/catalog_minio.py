import csv, io, json, os, re
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
import boto3, pydicom
from botocore.client import Config

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "data" / "metadata"
OUT.mkdir(parents=True, exist_ok=True)
FHIR_SAMPLE = int(os.getenv("FHIR_SAMPLE", "40"))  # 0 = tous les fichiers
env = {}
for line in (ROOT / "infra/.env").read_text(encoding="utf-8").splitlines():
    m = re.match(r"^([A-Z0-9_]+)=(.*)$", line.strip())
    if m:
        env[m.group(1)] = m.group(2).strip()
s3 = boto3.client("s3", endpoint_url=f"http://localhost:{env.get('MINIO_PORT','63020')}",
    aws_access_key_id=env["MINIO_ICEBERG_ACCESS_KEY"], aws_secret_access_key=env["MINIO_ICEBERG_SECRET_KEY"],
    config=Config(signature_version="s3v4"), region_name="us-east-1")

def list_objs(prefix):
    out = []
    for p in s3.get_paginator("list_objects_v2").paginate(Bucket="landing", Prefix=prefix):
        out += p.get("Contents", [])
    return out

def entry(file, table, fmt, cat, objs, rows, cols, hints=None, **extra):
    return {"file": file, "table": table, "format": fmt, "category": cat,
            "path": f"s3://landing/{objs[0]['Key'].rsplit('/',1)[0]}/" if objs else "",
            "size_bytes": sum(o["Size"] for o in objs), "n_files": len(objs),
            "modified": max((o["LastModified"] for o in objs), default=datetime.now(timezone.utc)).isoformat(),
            "rows": rows, "n_columns": len(cols), "columns": cols, "reference_hints": hints or [], **extra}

new = []
# ---- DNA : un seul jeu de colonnes, lignes totales
dna = list_objs("synthea/dna/")
if dna:
    header, total = None, 0
    for o in dna:
        txt = s3.get_object(Bucket="landing", Key=o["Key"])["Body"].read().decode("utf-8", "replace").splitlines()
        header = header or next(csv.reader(txt[:1]), [])
        total += max(len(txt) - 1, 0)
    new.append(entry("dna", "dna", "dna-csv", "genomic", dna, total,
        [{"name": h, "type": "VARCHAR", "missing_pct": 0.0} for h in header]))
    print(f"DNA   : {len(dna)} fichiers, {total} lignes")

# ---- FHIR : types de ressources et champs (echantillon)
fhir = list_objs("synthea/fhir/")
if fhir:
    sample = fhir if FHIR_SAMPLE == 0 else fhir[:FHIR_SAMPLE]
    count, keys = Counter(), defaultdict(Counter)
    for o in sample:
        bundle = json.loads(s3.get_object(Bucket="landing", Key=o["Key"])["Body"].read())
        for e in bundle.get("entry", []):
            r = e.get("resource", {})
            t = r.get("resourceType", "?")
            count[t] += 1
            for k in r:
                keys[t][k] += 1
    for t, n in sorted(count.items()):
        cols = [{"name": k, "type": "json", "missing_pct": round(100 * (n - c) / n, 2)} for k, c in sorted(keys[t].items())]
        hints = []
        for k, tgt in (("subject", "patients"), ("patient", "patients"), ("encounter", "encounters")):
            if k in keys[t] and t not in ("Patient", "Encounter"):
                hints.append({"column": k, "references": tgt})
        new.append(entry(f"fhir/{t}", f"fhir_{t.lower()}", "fhir", "clinical", fhir, n, cols, hints,
                         sampled_files=len(sample), total_files=len(fhir)))
    print(f"FHIR  : {len(sample)}/{len(fhir)} fichiers lus, {len(count)} types de ressources")

# ---- DICOM : en-tetes seulement (lecture partielle, aucune image telechargee)
dcm = list_objs("synthea/dicom/")
if dcm:
    fields = ["Modality", "Rows", "Columns", "BitsAllocated", "BodyPartExamined", "StudyDescription",
              "SeriesDescription", "Manufacturer"]
    present, mods, errs = Counter(), Counter(), 0
    for o in dcm:
        try:
            raw = s3.get_object(Bucket="landing", Key=o["Key"], Range="bytes=0-262143")["Body"].read()
            ds = pydicom.dcmread(io.BytesIO(raw), stop_before_pixels=True, force=True)
            for f in fields:
                if str(ds.get(f, "")).strip():
                    present[f] += 1
            mods[str(ds.get("Modality", "?"))] += 1
        except Exception:
            errs += 1
    n = len(dcm)
    new.append(entry("dicom", "dicom", "dicom", "imaging", dcm, n,
        [{"name": f, "type": "dicom-tag", "missing_pct": round(100 * (n - present[f]) / n, 2)} for f in fields],
        [], modalities=dict(mods), header_read_errors=errs))
    print(f"DICOM : {n} fichiers, modalites {dict(mods)}, erreurs {errs}")

# ---- fusion avec le catalogue CSV de l'etape 1
src = OUT / "synthea_metadata.json"
base = [e for e in json.loads(src.read_text(encoding="utf-8")) if e.get("format") == "csv"] if src.exists() else []
catalog = base + new
src.write_text(json.dumps(catalog, indent=2, ensure_ascii=False), encoding="utf-8")
with open(OUT / "synthea_metadata.csv", "w", newline="", encoding="utf-8") as fh:
    w = csv.writer(fh)
    w.writerow(["file", "format", "size_bytes", "rows", "column", "type", "missing_pct"])
    for c in catalog:
        for col in c["columns"]:
            w.writerow([c["file"], c["format"], c["size_bytes"], c["rows"], col["name"], col["type"], col["missing_pct"]])
print(f"\nTERMINE : {len(base)} CSV + {len(new)} entrees -> {src}")
