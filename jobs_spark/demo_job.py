"""
Job PySpark de démonstration : vérifie que l'image Spark fonctionne.

Test local :
    docker run --rm spark-jobs:0.1 /opt/spark/bin/spark-submit /opt/spark/app/demo_job.py
"""
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("demo-gitea-lab").getOrCreate()

df = spark.createDataFrame(
    [("Abidjan", 120), ("Bouaké", 45), ("Yamoussoukro", 30), ("Abidjan", 80)],
    ["ville", "montant"],
)

(df.groupBy("ville")
   .agg(F.sum("montant").alias("total"), F.count("*").alias("nb_lignes"))
   .orderBy(F.desc("total"))
   .show())

spark.stop()
