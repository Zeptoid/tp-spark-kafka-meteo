from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from meteo import KAFKA, HDFS, RACINE, SCHEMA_HISTORIQUE

spark = SparkSession.builder.appName("ex09_historique_hdfs").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

brut = (spark.read.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", "weather_history_raw")
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
        .select(F.from_json(F.col("value").cast("string"), SCHEMA_HISTORIQUE).alias("m"))
        .select("m.*")
        .dropDuplicates(["country", "city", "time"])
        .cache())

for ligne in brut.select("country", "city").distinct().collect():
    chemin = f"{HDFS}{RACINE}/{ligne.country}/{ligne.city}/weather_history_raw"
    ville = brut.where((F.col("country") == ligne.country) & (F.col("city") == ligne.city))
    ville.orderBy("time").coalesce(1).write.mode("overwrite").json(chemin)
    print(f"{ligne.city} : {ville.count()} lignes -> {chemin}")
