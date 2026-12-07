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
SUSPECT = re.compile(r"(ZIP|PHONE|SSN|DRIVERS|PASSPORT|POSTAL)", re.I)
NUMERIC = {"int", "long", "float", "double"}


def current_fields(meta):
    sid = meta["current-schema-id"]
    schema = next(s for s in meta["schemas"] if s["schema-id"] == sid)
    return [(f["name"], f["type"] if isinstance(f["type"], str) else "struct") for f in schema["fields"]]


tables, flagged = 0, []
prefix = "lake/warehouse/"
for p in s3.get_paginator("list_objects_v2").paginate(Bucket="lakehouse", Prefix=prefix):
    for o in p.get("Contents", []):
        if not o["Key"].endswith("/metadata/version-hint.text"):
            continue
        base = o["Key"][: -len("version-hint.text")]
        v = s3.get_object(Bucket="lakehouse", Key=o["Key"])["Body"].read().decode().strip()
        meta = json.loads(s3.get_object(Bucket="lakehouse", Key=f"{base}v{v}.metadata.json")["Body"].read())
        table = base[len(prefix):].split("/metadata/")[0].replace("/", ".")
        tables += 1
        for name, typ in current_fields(meta):
            if SUSPECT.search(name) and typ in NUMERIC:
                flagged.append((table, name, typ))
print(f"{tables} tables lues")
if flagged:
    print("Colonnes a risque (identifiant stocke comme un nombre) :")
    for t, n, ty in flagged:
        print(f"  {t:36s} {n:12s} {ty}")
else:
    print("Aucune colonne a risque.")
