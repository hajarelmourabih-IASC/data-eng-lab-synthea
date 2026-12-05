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

stats = defaultdict(lambda: {"parquet": 0, "metadata": 0, "bytes": 0})
prefix = "lake/warehouse/"
for p in s3.get_paginator("list_objects_v2").paginate(Bucket="lakehouse", Prefix=prefix):
    for o in p.get("Contents", []):
        parts = o["Key"][len(prefix):].split("/")
        if len(parts) < 3:
            continue
        t = f"{parts[0]}.{parts[1]}"
        s = stats[t]
        s["bytes"] += o["Size"]
        if o["Key"].endswith(".parquet"):
            s["parquet"] += 1
        if "/metadata/" in o["Key"]:
            s["metadata"] += 1

print(f"{'table':40s} {'parquet':>8s} {'metadata':>9s} {'Mo':>8s}")
for t in sorted(stats):
    s = stats[t]
    print(f"{t:40s} {s['parquet']:8d} {s['metadata']:9d} {s['bytes']/1e6:8.1f}")
print(f"\n{len(stats)} tables trouvées, total {sum(s['bytes'] for s in stats.values())/1e6:,.0f} Mo")
