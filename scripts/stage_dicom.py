import csv, io, os, re
from pathlib import Path
import boto3, pydicom
from botocore.client import Config

EP = os.getenv("MINIO_ENDPOINT")
KEY, SECRET = os.getenv("MINIO_KEY"), os.getenv("MINIO_SECRET")
if not (EP and KEY and SECRET):
    env = {}
    for line in (Path(__file__).resolve().parent.parent / "infra/.env").read_text(encoding="utf-8").splitlines():
        m = re.match(r"^([A-Z0-9_]+)=(.*)$", line.strip())
        if m:
            env[m.group(1)] = m.group(2).strip()
    EP = f"http://localhost:{env.get('MINIO_PORT','63020')}"
    KEY, SECRET = env["MINIO_ICEBERG_ACCESS_KEY"], env["MINIO_ICEBERG_SECRET_KEY"]
s3 = boto3.client("s3", endpoint_url=EP, aws_access_key_id=KEY, aws_secret_access_key=SECRET,
                  config=Config(signature_version="s3v4"), region_name="us-east-1")
FIELDS = ["Modality", "Rows", "Columns", "BitsAllocated", "BodyPartExamined",
          "StudyDescription", "SeriesDescription", "Manufacturer"]
rows = []
for p in s3.get_paginator("list_objects_v2").paginate(Bucket="landing", Prefix="synthea/dicom/"):
    for o in p.get("Contents", []):
        raw = s3.get_object(Bucket="landing", Key=o["Key"], Range="bytes=0-262143")["Body"].read()
        ds = pydicom.dcmread(io.BytesIO(raw), stop_before_pixels=True, force=True)
        rows.append([o["Key"], o["Size"]] + [str(ds.get(f, "")).strip() for f in FIELDS])
buf = io.StringIO()
w = csv.writer(buf)
w.writerow(["object_key", "size_bytes"] + FIELDS)
w.writerows(rows)
s3.put_object(Bucket="lakehouse", Key="lake/staging/dicom_metadata.csv", Body=buf.getvalue().encode("utf-8"))
print(f"dicom_metadata.csv : {len(rows)} lignes -> s3://lakehouse/lake/staging/")
