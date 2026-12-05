import os
from pyspark.sql import SparkSession, functions as F

EP, KEY, SECRET = os.environ["MINIO_ENDPOINT"], os.environ["MINIO_KEY"], os.environ["MINIO_SECRET"]
spark = (SparkSession.builder.appName("verify_gold")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lake.type", "hadoop")
    .config("spark.sql.catalog.lake.warehouse", "s3a://lakehouse/lake/warehouse")
    .config("spark.hadoop.fs.s3a.endpoint", EP)
    .config("spark.hadoop.fs.s3a.access.key", KEY)
    .config("spark.hadoop.fs.s3a.secret.key", SECRET)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

def total(t, col):
    return spark.table(f"lake.{t}").agg(F.sum(col)).collect()[0][0]

def n(t):
    return spark.table(f"lake.{t}").count()

print("== COHERENCE GOLD vs SILVER")
checks = [
    ("patients_par_genre", total("gold.patients_par_genre", "nb_patients"), n("synthea.patients")),
    ("encounters_par_classe", total("gold.encounters_par_classe", "nb"), n("synthea.encounters")),
    ("fhir_par_type", total("gold.fhir_par_type", "nb"), n("synthea.fhir_resources")),
    ("dicom_par_modalite", total("gold.dicom_par_modalite", "nb_images"), n("synthea.dicom_metadata")),
]
bad = 0
for name, gold, silver in checks:
    ok = gold == silver
    bad += 0 if ok else 1
    print(f"  {name:24s} gold={gold:>10,} silver={silver:>10,}  {'OK' if ok else 'ECART'}")
print(f"  {bad} ecart(s)")

print("\n== GOLD : contenu")
for t in ("patients_par_genre", "encounters_par_classe", "top_conditions"):
    print(f"-- gold.{t}")
    spark.table(f"lake.gold.{t}").show(10, truncate=60)

print("== ICEBERG : snapshots (versions) de gold.patients_par_genre")
spark.sql("SELECT snapshot_id, committed_at, operation FROM lake.gold.patients_par_genre.snapshots").show(truncate=False)
print("== ICEBERG : schema de synthea.patients (5 premieres colonnes)")
spark.table("lake.synthea.patients").printSchema()
print("VERIF TERMINEE")
