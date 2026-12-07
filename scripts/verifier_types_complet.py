import csv, json, re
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
ID_NAME = re.compile(r"(ZIP|PHONE|SSN|DRIVERS|PASSPORT|POSTAL)", re.I)
DATE_NAME = re.compile(r"(^|_)(DATE|START|STOP|BIRTHDATE|DEATHDATE|ONSET|EFFECTIVE)($|_)", re.I)
NUMERIC = {"int", "long", "float", "double"}
rows, flags = [], []
prefix = "lake/warehouse/"
for p in s3.get_paginator("list_objects_v2").paginate(Bucket="lakehouse", Prefix=prefix):
    for o in p.get("Contents", []):
        if not o["Key"].endswith("/metadata/version-hint.text"):
            continue
        base = o["Key"][: -len("version-hint.text")]
        v = s3.get_object(Bucket="lakehouse", Key=o["Key"])["Body"].read().decode().strip()
        meta = json.loads(s3.get_object(Bucket="lakehouse", Key=f"{base}v{v}.metadata.json")["Body"].read())
        table = base[len(prefix):].split("/metadata/")[0].replace("/", ".")
        sch = next(s for s in meta["schemas"] if s["schema-id"] == meta["current-schema-id"])
        for f in sch["fields"]:
            typ = f["type"] if isinstance(f["type"], str) else "struct"
            rows.append((table, f["name"], typ))
            if ID_NAME.search(f["name"]) and typ in NUMERIC:
                flags.append((table, f["name"], typ, "identifiant stocke en nombre"))
            if DATE_NAME.search(f["name"]) and typ == "string":
                flags.append((table, f["name"], typ, "date stockee en texte"))
with open("schemas_lakehouse.csv", "w", newline="", encoding="utf-8") as fh:
    w = csv.writer(fh); w.writerow(["table", "colonne", "type"]); w.writerows(rows)
print(f"{len(set(r[0] for r in rows))} tables, {len(rows)} colonnes ecrites dans schemas_lakehouse.csv")
if flags:
    print("A regarder :")
    for t, c, ty, why in flags:
        print(f"  {t:32s} {c:22s} {ty:8s} {why}")
else:
    print("Aucun type suspect (d'apres les noms de colonnes).")
