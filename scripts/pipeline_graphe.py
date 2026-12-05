import csv, io, os
from pathlib import Path
import boto3
from neo4j import GraphDatabase

env = dict(l.strip().split("=", 1) for l in Path("infra/.env").read_text(encoding="utf-8").splitlines()
           if "=" in l and not l.startswith("#"))
s3 = boto3.client("s3", endpoint_url=f"http://localhost:{env.get('MINIO_PORT','63020')}",
    aws_access_key_id=env["MINIO_ICEBERG_ACCESS_KEY"], aws_secret_access_key=env["MINIO_ICEBERG_SECRET_KEY"],
    region_name="us-east-1")
driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
driver.verify_connectivity()
SENSITIVE = {"SSN", "DRIVERS", "PASSPORT", "FIRST", "LAST", "MAIDEN", "ADDRESS", "BIRTHDATE"}

with driver.session() as s:
    for p in s3.get_paginator("list_objects_v2").paginate(Bucket="landing", Prefix="synthea/csv/"):
        for o in p.get("Contents", []):
            name = o["Key"].split("/")[-1]
            body = s3.get_object(Bucket="landing", Key=o["Key"])["Body"]
            reader = csv.DictReader(io.TextIOWrapper(io.BytesIO(body.read()), encoding="utf-8"))
            stats = {c: [set(), 0, None, 0] for c in reader.fieldnames}
            bad_dates = 0
            for row in reader:
                for c, v in row.items():
                    if v:
                        x = stats[c]
                        x[0].add(hash(v)); x[1] += 1
                        x[2] = len(v) if x[2] is None else min(x[2], len(v))
                        x[3] = max(x[3], len(v))
                if row.get("START") and row.get("STOP") and row["STOP"] < row["START"]:
                    bad_dates += 1
            cols = [{"id": f"{name}.{c}", "distinct": len(x[0]), "unique": x[1] > 0 and len(x[0]) == x[1],
                     "min": x[2], "max": x[3], "sensitive": c.upper() in SENSITIVE} for c, x in stats.items()]
            s.run("""UNWIND $cols AS m MATCH (c:LHColumn {id: m.id})
                     SET c.distinct_values=m.distinct, c.is_unique=m.unique,
                         c.min_length=m.min, c.max_length=m.max, c.sensitive=m.sensitive""", cols=cols).consume()
            s.run("MATCH (d:LHDataset {name:$n}) SET d.invalid_date_ranges=$b", n=name, b=bad_dates).consume()
            print(name, "ok - dates incoherentes :", bad_dates, flush=True)

    for q in Path("liens.cypher").read_text(encoding="utf-8").split(";\n"):
        if q.strip():
            s.run(q).consume()
    print("Liens auto_valeurs :", s.run(
        "MATCH ()-[r:DISCOVERED_REFERENCE {method:'auto_valeurs'}]->() RETURN count(r)").single()[0])
driver.close()
