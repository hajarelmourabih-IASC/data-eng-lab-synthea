import os
from pyspark.sql import SparkSession, functions as F

EP, KEY, SECRET = os.environ["MINIO_ENDPOINT"], os.environ["MINIO_KEY"], os.environ["MINIO_SECRET"]
spark = (SparkSession.builder.appName("gold_dna")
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

dna = spark.table("lake.synthea.dna_variants")
res = (dna.groupBy(F.col("CLINICAL_SIGNIFICANCE").alias("gravite"))
          .agg(F.count("*").alias("nb_variants"))
          .orderBy(F.desc("nb_variants")))
res.writeTo("lake.gold.dna_par_gravite").using("iceberg").createOrReplace()
print("== gold.dna_par_gravite")
spark.table("lake.gold.dna_par_gravite").show(20, truncate=False)
total = spark.table("lake.gold.dna_par_gravite").agg(F.sum("nb_variants")).collect()[0][0]
print("Total Gold:", total, "| Silver:", dna.count(), "|", "OK" if total == dna.count() else "ECART")
