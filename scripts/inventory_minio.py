import re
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

for bucket in ("landing", "lakehouse"):
    stats = defaultdict(lambda: [0, 0, None])
    try:
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket):
            for o in page.get("Contents", []):
                key = o["Key"]
                parts = key.split("/")
                folder = "/".join(parts[:2]) if len(parts) > 2 else (parts[0] if len(parts) > 1 else "(racine)")
                ext = key.rsplit(".", 1)[-1].lower() if "." in parts[-1] else "(aucune)"
                s = stats[(folder, ext)]
                s[0] += 1
                s[1] += o["Size"]
                s[2] = s[2] or key
    except Exception as e:
        print(f"\n== {bucket} : erreur {type(e).__name__} {str(e)[:120]}")
        continue
    print(f"\n== bucket {bucket}")
    if not stats:
        print("  (vide)")
    for (folder, ext), (n, size, ex) in sorted(stats.items()):
        print(f"  {folder:32s} .{ext:8s} {n:>6} fichiers {size/1e6:>9.1f} MB   ex: {ex}")
