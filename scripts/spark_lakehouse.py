"""Pipeline Spark : CSV (Bronze) -> Silver (Parquet) -> Iceberg -> Gold.

Execute dans le conteneur Spark avec le repo monte sur /work.
"""
import glob
import os

from pyspark.sql import SparkSession

CSV_DIR = os.getenv("CSV_DIR", "/work/datasets/synthea")
LAKE = os.getenv("LAKE_DIR", "/work/lakehouse_spark")

spark = (
    SparkSession.builder.appName("synthea_lakehouse")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lake.type", "hadoop")
    .config("spark.sql.catalog.lake.warehouse", os.getenv("WAREHOUSE", f"{LAKE}/warehouse"))
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.synthea")
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")

# --- 1. SILVER (Parquet) puis 2. ICEBERG
print("== Silver + Iceberg")
for path in sorted(glob.glob(f"{CSV_DIR}/*.csv")):
    name = os.path.splitext(os.path.basename(path))[0].lower()
    df = spark.read.option("header", True).option("inferSchema", True).csv(f"file://{path}")
    silver = f"{LAKE}/silver/{name}"
    df.write.mode("overwrite").parquet(f"file://{silver}")
    silver_df = spark.read.parquet(f"file://{silver}")
    silver_df.writeTo(f"lake.synthea.{name}").using("iceberg").createOrReplace()
    n = spark.table(f"lake.synthea.{name}").count()
    print(f"  lake.synthea.{name:22s} {n:>10,} lignes")


# --- 3. GOLD (colonnes detectees, rien d'invente)
def col(df, wanted):
    return {c.upper(): c for c in df.columns}.get(wanted)


def gold(name, df):
    df.writeTo(f"lake.gold.{name}").using("iceberg").createOrReplace()
    print(f"\n  -> lake.gold.{name}")
    spark.table(f"lake.gold.{name}").show(10, truncate=False)


print("== Gold")
patients = spark.table("lake.synthea.patients")
encounters = spark.table("lake.synthea.encounters")
conditions = spark.table("lake.synthea.conditions")

c = col(patients, "GENDER")
if c:
    gold("patients_par_genre", patients.groupBy(c).count().withColumnRenamed(c, "genre").withColumnRenamed("count", "nb_patients").orderBy("nb_patients", ascending=False))
c = col(encounters, "ENCOUNTERCLASS")
if c:
    gold("encounters_par_classe", encounters.groupBy(c).count().withColumnRenamed(c, "classe").withColumnRenamed("count", "nb").orderBy("nb", ascending=False))
c = col(conditions, "DESCRIPTION")
if c:
    gold("top_conditions", conditions.groupBy(c).count().withColumnRenamed(c, "condition").withColumnRenamed("count", "nb").orderBy("nb", ascending=False).limit(20))

print("\nTERMINE ->", LAKE)
spark.stop()
