import os
from pyspark.sql import SparkSession, functions as F

EP, KEY, SECRET = os.environ["MINIO_ENDPOINT"], os.environ["MINIO_KEY"], os.environ["MINIO_SECRET"]
LAND = "s3a://landing/synthea"
WH = "s3a://lakehouse/lake/warehouse"
CSV_TABLES = ["allergies", "careplans", "conditions", "devices", "encounters", "imaging_studies",
              "immunizations", "medications", "observations", "organizations", "patients",
              "payer_transitions", "payers", "procedures", "providers", "supplies"]

spark = (SparkSession.builder.appName("synthea_lakehouse_all")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lake.type", "hadoop")
    .config("spark.sql.catalog.lake.warehouse", WH)
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.hadoop.fs.s3a.endpoint", EP)
    .config("spark.hadoop.fs.s3a.access.key", KEY)
    .config("spark.hadoop.fs.s3a.secret.key", SECRET)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
for ns in ("synthea", "gold"):
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{ns}")


def save(df, ident):
    df.writeTo(f"lake.{ident}").using("iceberg").createOrReplace()
    print(f"  lake.{ident:36s} {spark.table('lake.' + ident).count():>10,} lignes", flush=True)


def ci(df, name):
    return next((c for c in df.columns if c.upper() == name.upper()), None)


print("== CSV (Silver Iceberg)")
for t in CSV_TABLES:
    df = spark.read.option("header", True).option("inferSchema", True).csv(f"{LAND}/csv/{t}.csv")
    save(df, f"synthea.{t}")

print("== DNA")
dna = (spark.read.option("header", True).csv(f"{LAND}/dna/*.csv")
       .withColumn("source_file", F.input_file_name()))
save(dna, "synthea.dna_variants")

print("== FHIR (une ligne par ressource, JSON complet conserve)")
spark.conf.set("spark.sql.caseSensitive", "true")
bundles = spark.read.option("multiLine", True).json(f"{LAND}/fhir/*.json")
fhir = (bundles.select(F.input_file_name().alias("source_file"), F.explode("entry").alias("e"))
    .select("source_file",
            F.col("e.resource.resourceType").alias("resource_type"),
            F.col("e.resource.id").alias("resource_id"),
            F.to_json(F.col("e.resource")).alias("resource_json"))
    .withColumn("patient_ref", F.coalesce(F.get_json_object("resource_json", "$.subject.reference"),
                                          F.get_json_object("resource_json", "$.patient.reference")))
    .withColumn("encounter_ref", F.get_json_object("resource_json", "$.encounter.reference")))
save(fhir, "synthea.fhir_resources")
spark.conf.set("spark.sql.caseSensitive", "false")

print("== DICOM (metadonnees)")
dicom = spark.read.option("header", True).option("inferSchema", True) \
    .csv("s3a://lakehouse/lake/staging/dicom_metadata.csv")
save(dicom, "synthea.dicom_metadata")

print("== Gold")
pat, enc, cond = (spark.table(f"lake.synthea.{t}") for t in ("patients", "encounters", "conditions"))
g = ci(pat, "GENDER"); e = ci(enc, "ENCOUNTERCLASS"); d = ci(cond, "DESCRIPTION")
save(pat.groupBy(F.col(g).alias("genre")).agg(F.count("*").alias("nb_patients")).orderBy(F.desc("nb_patients")), "gold.patients_par_genre")
save(enc.groupBy(F.col(e).alias("classe")).agg(F.count("*").alias("nb")).orderBy(F.desc("nb")), "gold.encounters_par_classe")
save(cond.groupBy(F.col(d).alias("condition")).agg(F.count("*").alias("nb")).orderBy(F.desc("nb")).limit(20), "gold.top_conditions")
save(spark.table("lake.synthea.fhir_resources").groupBy("resource_type").agg(F.count("*").alias("nb")).orderBy(F.desc("nb")), "gold.fhir_par_type")
save(spark.table("lake.synthea.dicom_metadata").groupBy("Modality").agg(F.count("*").alias("nb_images")), "gold.dicom_par_modalite")
print("\nTERMINE ->", WH)
