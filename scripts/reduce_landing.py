import os, re, sys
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

KEEP = {"synthea/dicom/": int(os.getenv("KEEP_DICOM", "10")), "synthea/fhir/": int(os.getenv("KEEP_FHIR", "60"))}
delete = "--delete" in sys.argv
for prefix, keep in KEEP.items():
    objs = []
    for p in s3.get_paginator("list_objects_v2").paginate(Bucket="landing", Prefix=prefix):
        objs += p.get("Contents", [])
    objs.sort(key=lambda o: o["Key"])
    drop = objs[keep:]
    mb = sum(o["Size"] for o in drop) / 1e6
    print(f"{prefix:16s} garde {min(keep, len(objs))}/{len(objs)}, supprime {len(drop)} fichiers ({mb:,.0f} MB)")
    if delete:
        for i in range(0, len(drop), 1000):
            s3.delete_objects(Bucket="landing", Delete={"Objects": [{"Key": o["Key"]} for o in drop[i:i+1000]], "Quiet": True})
print("SUPPRIME" if delete else "Simulation seulement. Relance avec --delete pour supprimer.")
