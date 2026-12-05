import os, re, sys
from pathlib import Path
import boto3, duckdb, pyarrow as pa, pyarrow.parquet as pq
from botocore.client import Config
from pyiceberg.catalog.sql import SqlCatalog

ROOT = Path(__file__).resolve().parent.parent
CSV_DIR = Path(os.getenv("CSV_DIR", ROOT / "datasets/synthea"))
LAKE = Path(os.getenv("LAKE_DIR", ROOT / "lakehouse_local"))
SILVER, GOLD = LAKE / "silver", LAKE / "gold"
for d in (CSV_DIR, SILVER, GOLD):
    d.mkdir(parents=True, exist_ok=True)

# --- identifiants depuis infra/.env
env = {}
for line in (ROOT / "infra/.env").read_text(encoding="utf-8").splitlines():
    m = re.match(r"^([A-Z0-9_]+)=(.*)$", line.strip())
    if m:
        env[m.group(1)] = m.group(2).strip()

# --- 1. BRONZE : telechargement des CSV (hors dna/) depuis MinIO
s3 = boto3.client(
    "s3",
    endpoint_url=f"http://localhost:{env.get('MINIO_PORT', '63020')}",
    aws_access_key_id=env["MINIO_ICEBERG_ACCESS_KEY"],
    aws_secret_access_key=env["MINIO_ICEBERG_SECRET_KEY"],
    config=Config(signature_version="s3v4"),
    region_name="us-east-1",
)
print("== 1. Telechargement CSV")
for page in s3.get_paginator("list_objects_v2").paginate(Bucket="landing", Prefix="synthea/"):
    for o in page.get("Contents", []):
        k = o["Key"]
        if not k.lower().endswith(".csv") or "/dna/" in k:
            continue
        dest = CSV_DIR / os.path.basename(k)
        if dest.exists() and dest.stat().st_size == o["Size"]:
            continue
        s3.download_file("landing", k, str(dest))
        print(f"  {o['Size']/1e6:8.1f} MB  {dest.name}")

# --- 2. SILVER : CSV -> Parquet
print("== 2. Silver (Parquet)")
con = duckdb.connect()
tables = {}
for f in sorted(CSV_DIR.glob("*.csv")):
    name = f.stem.lower()
    out = SILVER / f"{name}.parquet"
    con.execute(
        f"COPY (SELECT * FROM read_csv_auto('{f.as_posix()}', sample_size=100000, ignore_errors=true)) "
        f"TO '{out.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)"
    )
    n = con.execute(f"SELECT count(*) FROM read_parquet('{out.as_posix()}')").fetchone()[0]
    tables[name] = out
    print(f"  {name:28s} {n:>10,} lignes")
if not tables:
    sys.exit("Aucun CSV trouve : verifie que MinIO tourne et que landing/synthea/ contient des CSV.")

# --- 3. ICEBERG (catalogue SQLite local)
print("== 3. Iceberg")
(LAKE / "warehouse").mkdir(exist_ok=True)
cat = SqlCatalog(
    "local",
    uri=f"sqlite:///{(LAKE / 'catalog.db').as_posix()}",
    warehouse="file://" + (LAKE / "warehouse").resolve().as_posix(),
)
try:
    cat.create_namespace("synthea")
except Exception:
    pass
for name, p in tables.items():
    ident = f"synthea.{name}"
    pf = pq.ParquetFile(p)
    if cat.table_exists(ident):
        cat.drop_table(ident)
    t = cat.create_table(ident, schema=pf.schema_arrow)
    for b in pf.iter_batches(batch_size=200_000):
        t.append(pa.Table.from_batches([b], schema=pf.schema_arrow))
    print(f"  {ident}: OK")

# --- 4. GOLD : agregations (seulement si les colonnes existent)
print("== 4. Gold")


def cols(t):
    if t not in tables:
        return {}
    rows = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{tables[t].as_posix()}')").fetchall()
    return {r[0].upper(): r[0] for r in rows}


def gold(name, sql):
    out = GOLD / f"{name}.parquet"
    con.execute(f"COPY ({sql}) TO '{out.as_posix()}' (FORMAT PARQUET)")
    print(f"\n  -> gold/{name}")
    print(con.execute(f"SELECT * FROM read_parquet('{out.as_posix()}') LIMIT 10").fetchdf().to_string(index=False))


def P(t):
    return f"read_parquet('{tables[t].as_posix()}')"


pc, ec, cc = cols("patients"), cols("encounters"), cols("conditions")
if "GENDER" in pc:
    gold("patients_par_genre", f'SELECT "{pc["GENDER"]}" AS genre, count(*) AS nb_patients FROM {P("patients")} GROUP BY 1 ORDER BY 2 DESC')
if "ENCOUNTERCLASS" in ec:
    gold("encounters_par_classe", f'SELECT "{ec["ENCOUNTERCLASS"]}" AS classe, count(*) AS nb FROM {P("encounters")} GROUP BY 1 ORDER BY 2 DESC')
if "DESCRIPTION" in cc:
    gold("top_conditions", f'SELECT "{cc["DESCRIPTION"]}" AS condition, count(*) AS nb FROM {P("conditions")} GROUP BY 1 ORDER BY 2 DESC LIMIT 20')
print("\nTERMINE ->", LAKE)
