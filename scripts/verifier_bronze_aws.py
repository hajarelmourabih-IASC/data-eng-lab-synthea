"""Verifie que les fichiers de landing/synthea viennent bien du bucket public AWS synthea-open-data :
meme nom, meme taille. Lecture seule (ne telecharge aucun fichier, liste seulement).

Usage : uv run --no-project --with boto3 python scripts/verifier_bronze_aws.py
"""
import re
from pathlib import Path

import boto3
from botocore import UNSIGNED
from botocore.client import Config

ROOT = Path(__file__).resolve().parent.parent
env = {}
for line in (ROOT / "infra/.env").read_text(encoding="utf-8").splitlines():
    m = re.match(r"^([A-Z0-9_]+)=(.*)$", line.strip())
    if m:
        env[m.group(1)] = m.group(2).strip()
minio = boto3.client("s3", endpoint_url=f"http://localhost:{env.get('MINIO_PORT','63020')}",
                     aws_access_key_id=env["MINIO_ICEBERG_ACCESS_KEY"],
                     aws_secret_access_key=env["MINIO_ICEBERG_SECRET_KEY"],
                     config=Config(signature_version="s3v4"), region_name="us-east-1")
aws = boto3.client("s3", region_name="us-east-1", config=Config(signature_version=UNSIGNED))

AWS_BUCKET, AWS_PREFIX = "synthea-open-data", "coherent/unzipped/"


def listing(client, bucket, prefix):
    out = {}
    for p in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for o in p.get("Contents", []):
            if not o["Key"].endswith("/"):
                out[o["Key"]] = o["Size"]
    return out


total_bad = 0
for cat in ("csv", "dna", "fhir", "dicom"):
    mine = listing(minio, "landing", f"synthea/{cat}/")
    src = listing(aws, AWS_BUCKET, f"{AWS_PREFIX}{cat}/")
    same = diff = absent = 0
    for key, size in mine.items():
        source_key = AWS_PREFIX + key[len("synthea/"):]
        if source_key not in src:
            absent += 1
        elif src[source_key] != size:
            diff += 1
        else:
            same += 1
    total_bad += diff + absent
    print(f"{cat:6s} landing={len(mine):4d}  aws={len(src):5d}  identiques={same:4d}  "
          f"taille differente={diff}  absents d'AWS={absent}")
print("\nTOUT CORRESPOND A LA SOURCE" if total_bad == 0 else f"\n{total_bad} fichier(s) ne correspondent pas")
