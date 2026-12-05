import os, sys
import boto3
from botocore.client import Config

s3 = boto3.client(
    "s3",
    endpoint_url=os.getenv("MINIO_ENDPOINT", "http://localhost:63020"),
    aws_access_key_id=os.environ["MINIO_USER"],
    aws_secret_access_key=os.environ["MINIO_PASSWORD"],
    config=Config(signature_version="s3v4"),
    region_name="us-east-1",
)
bucket = os.getenv("MINIO_BUCKET", "landing")
prefix = os.getenv("MINIO_PREFIX", "synthea/")
out = os.getenv("CSV_DIR", "datasets/synthea")
download = "--download" in sys.argv

os.makedirs(out, exist_ok=True)
total = 0
for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
    for o in page.get("Contents", []):
        key = o["Key"]
        if not key.lower().endswith(".csv"):
            continue
        total += o["Size"]
        print(f"{o['Size']/1e6:10.1f} MB  {key}")
        if download:
            dest = os.path.join(out, os.path.basename(key))
            s3.download_file(bucket, key, dest)
            print(f"    -> {dest}")
print(f"\nTOTAL CSV : {total/1e6:.1f} MB")
