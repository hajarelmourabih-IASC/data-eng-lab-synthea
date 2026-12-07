import csv, io, re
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


def zip_stats(rows, col):
    vals = [r[col].strip() for r in rows if r.get(col, "").strip()]
    return len(vals), sum(v.startswith("0") for v in vals), sum(len(v) != 5 for v in vals)


for t in ("patients", "organizations", "providers", "payers"):
    text = s3.get_object(Bucket="landing", Key=f"synthea/csv/{t}.csv")["Body"].read().decode("utf-8-sig")
    rows = list(csv.DictReader(io.StringIO(text)))
    col = next((c for c in rows[0] if c.upper() == "ZIP"), None)
    if not col:
        print(f"{t:14s} pas de colonne ZIP")
        continue
    n, zero, bad = zip_stats(rows, col)
    print(f"{t:14s} ZIP renseignes={n:>6}  commencent par 0={zero:>6}  longueur differente de 5={bad:>6}")
print("\nSi 'commencent par 0' est superieur a 0, le zero initial est perdu dans Silver : lance la correction (FIX_ZIP=1).")
