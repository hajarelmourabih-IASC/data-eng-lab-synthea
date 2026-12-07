import json, re
from collections import defaultdict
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
keys = []
for p in s3.get_paginator("list_objects_v2").paginate(Bucket="landing", Prefix="synthea/fhir/"):
    keys += [o["Key"] for o in p.get("Contents", []) if o["Key"].endswith(".json")]
print(len(keys), "fichiers FHIR ; lecture de 3")
fields, counts, enc = defaultdict(set), defaultdict(int), None
for k in keys[:3]:
    b = json.loads(s3.get_object(Bucket="landing", Key=k)["Body"].read())
    for e in b.get("entry", []):
        r = e.get("resource", {})
        t = r.get("resourceType")
        counts[t] += 1
        fields[t] |= set(r.keys())
        if t == "Encounter" and enc is None:
            enc = r
print("\nTypes dans l'echantillon :")
for t, n in sorted(counts.items(), key=lambda x: -x[1]):
    print(f"  {t:28s} {n:5d}  champs : {sorted(fields[t])}")
print("\nExemple Encounter.type :", json.dumps(enc.get("type") if enc else None, ensure_ascii=False)[:400])
print("Exemple Encounter.class :", json.dumps(enc.get("class") if enc else None, ensure_ascii=False)[:200])
