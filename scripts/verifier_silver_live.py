"""Compare le nombre de lignes de Bronze (compte en direct) avec celui de chaque table Silver,
lu dans le registre Iceberg (metadata), sans ecrire de chiffre a la main. Lecture seule.

Usage : uv run --no-project --with boto3 python scripts/verifier_silver_live.py
"""
import json
import re
import sys
from pathlib import Path

import boto3
from botocore.client import Config

ROOT = Path(__file__).resolve().parent.parent
env = {}
for line in (ROOT / "infra/.env").read_text(encoding="utf-8").splitlines():
    m = re.match(r"^([A-Z0-9_]+)=(.*)$", line.strip())
    if m:
        env[m.group(1)] = m.group(2).strip()
s3 = boto3.client("s3", endpoint_url=f"http://localhost:{env.get('MINIO_PORT','63020')}",
                  aws_access_key_id=env["MINIO_ICEBERG_ACCESS_KEY"],
                  aws_secret_access_key=env["MINIO_ICEBERG_SECRET_KEY"],
                  config=Config(signature_version="s3v4"), region_name="us-east-1")

CSV_TABLES = ["allergies", "careplans", "conditions", "devices", "encounters", "imaging_studies",
              "immunizations", "medications", "observations", "organizations", "patients",
              "payer_transitions", "payers", "procedures", "providers", "supplies"]
WH = "lake/warehouse/synthea"


def keys(prefix):
    for p in s3.get_paginator("list_objects_v2").paginate(Bucket="landing", Prefix=prefix):
        for o in p.get("Contents", []):
            yield o["Key"]


def csv_rows(key):
    n = sum(1 for line in s3.get_object(Bucket="landing", Key=key)["Body"].iter_lines() if line.strip())
    return max(n - 1, 0)


def silver_rows(table):
    """Lit version-hint.text, puis vN.metadata.json, puis total-records du snapshot courant."""
    base = f"{WH}/{table}/metadata/"
    version = int(s3.get_object(Bucket="lakehouse", Key=base + "version-hint.text")["Body"].read().decode().strip())
    meta = json.load(s3.get_object(Bucket="lakehouse", Key=f"{base}v{version}.metadata.json")["Body"])
    current = meta.get("current-snapshot-id")
    for snap in meta.get("snapshots", []):
        if snap["snapshot-id"] == current:
            return int(snap["summary"].get("total-records", 0))
    return 0


bad = 0


def report(name, bronze, silver):
    global bad
    ok = bronze == silver
    bad += 0 if ok else 1
    print(f"{name:24s} bronze={bronze:>10,} silver={silver:>10,}  {'OK' if ok else 'ECART'}")


print("== CSV")
for t in CSV_TABLES:
    report(t, csv_rows(f"synthea/csv/{t}.csv"), silver_rows(t))
print("== DNA")
report("dna_variants",
       sum(csv_rows(k) for k in keys("synthea/dna/") if k.endswith(".csv")), silver_rows("dna_variants"))
print("== FHIR (ressources dans les bundles)")
n = 0
for k in keys("synthea/fhir/"):
    if k.endswith(".json"):
        n += len(json.load(s3.get_object(Bucket="landing", Key=k)["Body"]).get("entry", []))
report("fhir_resources", n, silver_rows("fhir_resources"))
print("== DICOM")
report("dicom_metadata", sum(1 for _ in keys("synthea/dicom/")), silver_rows("dicom_metadata"))
print(f"\n{bad} ecart(s)")
sys.exit(1 if bad else 0)
