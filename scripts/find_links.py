import csv, io, json, re
from collections import defaultdict
from pathlib import Path
import boto3

env = dict(l.strip().split("=", 1) for l in Path("infra/.env").read_text(encoding="utf-8").splitlines()
           if "=" in l and not l.startswith("#"))
s3 = boto3.client("s3", endpoint_url=f"http://localhost:{env.get('MINIO_PORT','63020')}",
    aws_access_key_id=env["MINIO_ICEBERG_ACCESS_KEY"], aws_secret_access_key=env["MINIO_ICEBERG_SECRET_KEY"],
    region_name="us-east-1")
def get(key): return s3.get_object(Bucket="landing", Key=key)["Body"].read()

patients = {r["Id"] for r in csv.DictReader(io.StringIO(get("synthea/csv/patients.csv").decode("utf-8")))}
found = defaultdict(set)
for page in s3.get_paginator("list_objects_v2").paginate(Bucket="landing", Prefix="synthea/fhir/"):
    for o in page.get("Contents", []):
        for entry in json.loads(get(o["Key"])).get("entry", []):
            r = entry["resource"]
            for field in ("subject", "patient"):
                ref = (r.get(field) or {}).get("reference")
                if ref:
                    found[(r["resourceType"], field)].add(re.split(r"[:/]", ref)[-1])
for (kind, field), ids in sorted(found.items()):
    n = len(ids & patients)
    print(f"fhir/{kind}.{field}: {n}/{len(ids)} trouves dans patients.csv ({100*n/len(ids):.1f} %)")
