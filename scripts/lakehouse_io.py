import re, sys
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
BUCKET, DIR = "lakehouse", ROOT / "export_lakehouse"
mode = sys.argv[1] if len(sys.argv) > 1 else ""
n = size = 0
if mode == "export":
    for p in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="lake/"):
        for o in p.get("Contents", []):
            dest = DIR / o["Key"]
            dest.parent.mkdir(parents=True, exist_ok=True)
            s3.download_file(BUCKET, o["Key"], str(dest))
            n += 1; size += o["Size"]
    print(f"{n} fichiers, {size/1e6:.1f} Mo -> {DIR}")
elif mode == "import":
    for f in DIR.rglob("*"):
        if f.is_file():
            s3.upload_file(str(f), BUCKET, f.relative_to(DIR).as_posix())
            n += 1; size += f.stat().st_size
    print(f"{n} fichiers, {size/1e6:.1f} Mo envoyes vers le bucket {BUCKET}")
else:
    sys.exit("usage : lakehouse_io.py export|import")
