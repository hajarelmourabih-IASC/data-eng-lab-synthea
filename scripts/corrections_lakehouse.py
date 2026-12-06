import os
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructField, StructType, StringType

EP, KEY, SECRET = os.environ["MINIO_ENDPOINT"], os.environ["MINIO_KEY"], os.environ["MINIO_SECRET"]
FIX_ZIP = os.getenv("FIX_ZIP") == "1"
LAND = "s3a://landing/synthea"

spark = (SparkSession.builder.appName("corrections_lakehouse")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lake.type", "hadoop")
    .config("spark.sql.catalog.lake.warehouse", "s3a://lakehouse/lake/warehouse")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.hadoop.fs.s3a.endpoint", EP)
    .config("spark.hadoop.fs.s3a.access.key", KEY)
    .config("spark.hadoop.fs.s3a.secret.key", SECRET)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
results = {}


def step(name):
    def deco(fn):
        print(f"\n=== {name}", flush=True)
        try:
            fn()
            results[name] = "OK"
        except Exception as e:
            results[name] = f"ECHEC : {type(e).__name__}: {str(e)[:200]}"
            print(results[name], flush=True)
        return fn
    return deco


@step("1. Gold DNA par gravite")
def _():
    dna = spark.table("lake.synthea.dna_variants")
    col = next((c for c in dna.columns if "CLINICAL" in c.upper()), None)
    if not col:
        raise RuntimeError(f"colonne de gravite introuvable, colonnes : {dna.columns}")
    res = dna.groupBy(F.col(col).alias("gravite")).agg(F.count("*").alias("nb_variants")).orderBy(F.desc("nb_variants"))
    res.writeTo("lake.gold.dna_par_gravite").using("iceberg").createOrReplace()
    t = spark.table("lake.gold.dna_par_gravite")
    t.show(20, truncate=False)
    total, n = t.agg(F.sum("nb_variants")).collect()[0][0], dna.count()
    print(f"Total Gold: {total} | Silver: {n} | {'OK' if total == n else 'ECART'}")
    assert total == n


@step("2. Tables FHIR aplaties (Patient, Condition, Observation, Encounter)")
def _():
    specs = {
        "Patient": {"gender": "$.gender", "birth_date": "$.birthDate", "deceased": "$.deceasedDateTime",
                    "city": "$.address[0].city", "state": "$.address[0].state",
                    "postal_code": "$.address[0].postalCode", "marital_status": "$.maritalStatus.text"},
        "Condition": {"code_display": "$.code.coding[0].display", "clinical_status": "$.clinicalStatus.coding[0].code",
                      "onset": "$.onsetDateTime", "abatement": "$.abatementDateTime"},
        "Observation": {"code_display": "$.code.coding[0].display", "effective": "$.effectiveDateTime",
                        "value": "$.valueQuantity.value", "unit": "$.valueQuantity.unit"},
        "Encounter": {"class_code": "$.class.code", "period_start": "$.period.start",
                      "period_end": "$.period.end", "type_text": "$.type[0].text"},
    }
    base = spark.table("lake.synthea.fhir_resources")
    for rtype, fields in specs.items():
        d = base.filter(F.col("resource_type") == rtype)
        cols = [F.col("resource_id"), F.col("patient_ref"), F.col("encounter_ref")] + \
               [F.get_json_object("resource_json", p).alias(n) for n, p in fields.items()]
        out = d.select(*cols)
        name = f"lake.synthea.fhir_{rtype.lower()}"
        out.writeTo(name).using("iceberg").createOrReplace()
        t = spark.table(name)
        n_out, n_src = t.count(), d.count()
        nn = t.agg(*[F.count(c).alias(c) for c in t.columns]).collect()[0].asDict()
        print(f"{name}: {n_out} lignes (source {n_src}) {'OK' if n_out == n_src else 'ECART'}")
        print("  valeurs non vides par colonne :", nn)
        assert n_out == n_src


@step("3. Demonstration du versionnement Iceberg")
def _():
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.demo")
    spark.sql("DROP TABLE IF EXISTS lake.demo.versions")
    spark.table("lake.gold.patients_par_genre").writeTo("lake.demo.versions").using("iceberg").create()
    q = "SELECT snapshot_id, committed_at, operation FROM lake.demo.versions.snapshots ORDER BY committed_at"
    s1 = spark.sql(q).collect()[-1]["snapshot_id"]
    n1 = spark.table("lake.demo.versions").count()
    print(f"Version 1 (snapshot {s1}) : {n1} lignes")
    spark.sql("INSERT INTO lake.demo.versions VALUES ('TEST', CAST(1 AS BIGINT))")
    print("Snapshots apres ajout d'une ligne :")
    spark.sql(q).show(truncate=False)
    n2 = spark.table("lake.demo.versions").count()
    old = spark.read.option("snapshot-id", str(s1)).format("iceberg").load("lake.demo.versions").count()
    print(f"Table actuelle : {n2} lignes | lue a la version 1 (retour dans le temps) : {old} lignes")
    spark.sql(f"CALL lake.system.rollback_to_snapshot('demo.versions', {s1})")
    n3 = spark.table("lake.demo.versions").count()
    print(f"Apres retour en arriere : {n3} lignes")
    assert (n2, old, n3) == (n1 + 1, n1, n1)


@step("4. Correction du type ZIP (patients, payers)")
def _():
    if not FIX_ZIP:
        print("ignore (FIX_ZIP=1 non defini)")
        return
    for t in ("patients", "payers"):
        p = f"{LAND}/csv/{t}.csv"
        base = spark.read.option("header", True).option("inferSchema", True).csv(p)
        zc = next((c for c in base.columns if c.upper() == "ZIP"), None)
        if not zc:
            print(f"{t}: pas de colonne ZIP")
            continue
        fields = [StructField(f.name, StringType(), True) if f.name == zc else f for f in base.schema.fields]
        df = spark.read.option("header", True).schema(StructType(fields)).csv(p)
        n_src = df.count()
        df.writeTo(f"lake.synthea.{t}").using("iceberg").createOrReplace()
        out = spark.table(f"lake.synthea.{t}")
        n_out = out.count()
        print(f"{t}: ZIP en {dict(out.dtypes)[zc]} | {n_out} lignes (source {n_src}) {'OK' if n_out == n_src else 'ECART'}")
        print("  exemple de ZIP :", [r[zc] for r in out.select(zc).limit(3).collect()])
        assert n_out == n_src


print("\n===== BILAN")
for k, v in results.items():
    print(f"{k} -> {v}")
