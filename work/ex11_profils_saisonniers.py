from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from meteo import HDFS, RACINE, SCHEMA_HISTORIQUE

spark = SparkSession.builder.appName("ex11_profils_saisonniers").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

hist = (spark.read.schema(SCHEMA_HISTORIQUE).json(f"{HDFS}{RACINE}/*/*/weather_history_raw")
        .withColumn("month", F.month(F.to_timestamp("time", "yyyy-MM-dd'T'HH:mm")))
        .withColumn("vent", F.col("wind_speed_10m") / 3.6)
        # mêmes seuils que l'exercice 4 : level_1 ou level_2
        .withColumn("alerte_vent", (F.col("vent") >= 10).cast("int"))
        .withColumn("alerte_chaleur", (F.col("temperature_2m") >= 25).cast("int")))

profils = (hist.groupBy("country", "city", "month")
           .agg(F.round(F.avg("temperature_2m"), 2).alias("temp_mean"),
                F.round(F.avg("vent"), 2).alias("wind_mean"),
                F.round(F.avg("alerte_vent"), 4).alias("prob_alerte_vent"),
                F.round(F.avg("alerte_chaleur"), 4).alias("prob_alerte_chaleur"),
                F.round(F.avg(F.greatest("alerte_vent", "alerte_chaleur")), 4).alias("alert_probability"),
                F.count("*").alias("nb_heures"))
           .cache())

for ligne in profils.select("country", "city").distinct().collect():
    chemin = f"{HDFS}{RACINE}/{ligne.country}/{ligne.city}/seasonal_profile"
    ville = profils.where((F.col("country") == ligne.country) & (F.col("city") == ligne.city))
    ville.orderBy("month").coalesce(1).write.mode("overwrite").json(chemin)
    print(f"{ligne.city} -> {chemin}")

profils.orderBy("country", "city", "month").show(100, truncate=False)
