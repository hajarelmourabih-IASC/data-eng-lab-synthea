import json, re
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
    aws_access_key_id=env["MINIO_ICEBERG_ACCESS_KEY"], aws_secret_access_key=env["MINIO_ICEBERG_SECRET_KEY"],
    config=Config(signature_version="s3v4"), region_name="us-east-1")

SILVER = {"allergies": 707, "careplans": 14115, "conditions": 35874, "devices": 552,
          "encounters": 285339, "imaging_studies": 6262, "immunizations": 35500,
          "medications": 371210, "observations": 1480409, "organizations": 2535,
          "patients": 3539, "payer_transitions": 16328, "payers": 10, "procedures": 134385,
          "providers": 13920, "supplies": 0}
SILVER_DNA, SILVER_FHIR, SILVER_DICOM = 286258, 92094, 10


def keys(prefix):
    for p in s3.get_paginator("list_objects_v2").paginate(Bucket="landing", Prefix=prefix):
        for o in p.get("Contents", []):
            yield o["Key"]


def csv_rows(key):
    n = sum(1 for line in s3.get_object(Bucket="landing", Key=key)["Body"].iter_lines() if line.strip())
    return max(n - 1, 0)


bad = 0
def report(name, bronze, silver):
    global bad
    ok = bronze == silver
    bad += 0 if ok else 1
    print(f"{name:28s} bronze={bronze:>10,} silver={silver:>10,}  {'OK' if ok else 'ECART'}")


print("== CSV")
for t, s in SILVER.items():
    report(t, csv_rows(f"synthea/csv/{t}.csv"), s)
print("== DNA")
report("dna_variants", sum(csv_rows(k) for k in keys("synthea/dna/") if k.endswith(".csv")), SILVER_DNA)
print("== FHIR (ressources dans les bundles)")
n = 0
for k in keys("synthea/fhir/"):
    if k.endswith(".json"):
        n += len(json.load(s3.get_object(Bucket="landing", Key=k)["Body"]).get("entry", []))
report("fhir_resources", n, SILVER_FHIR)
print("== DICOM")
report("dicom_metadata", sum(1 for _ in keys("synthea/dicom/")), SILVER_DICOM)
print(f"\n{bad} ecart(s)")
