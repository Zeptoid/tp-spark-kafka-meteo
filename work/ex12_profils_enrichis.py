import json
from collections import defaultdict
from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from meteo import HDFS, RACINE, SCHEMA_HISTORIQUE, client_hdfs, ecrire_lignes

spark = SparkSession.builder.appName("ex12_profils_enrichis").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

profils = spark.read.json(f"{HDFS}{RACINE}/*/*/seasonal_profile")

# grille ville x 12 mois : un mois absent du profil ressort avec des valeurs nulles
villes = profils.select("country", "city").distinct()
grille = villes.crossJoin(spark.range(1, 13).select(F.col("id").cast("long").alias("month")))
profils = grille.join(profils, ["country", "city", "month"], "left")

print("=== Validation des profils ===")
nb_mois = profils.groupBy("country", "city").agg(F.count("temp_mean").alias("mois_presents"))
nb_mois.orderBy("country", "city").show(truncate=False)

colonnes = ["temp_mean", "wind_mean", "alert_probability"]
manquantes = F.concat_ws(",", *[F.when(F.col(c).isNull(), F.lit(c)) for c in colonnes])
profils = profils.withColumn("valeurs_manquantes", manquantes)
profils.where(F.col("valeurs_manquantes") != "").select("country", "city", "month", "valeurs_manquantes").show()

hist = (spark.read.schema(SCHEMA_HISTORIQUE).json(f"{HDFS}{RACINE}/*/*/weather_history_raw")
        .withColumn("month", F.month(F.to_timestamp("time", "yyyy-MM-dd'T'HH:mm")))
        .withColumn("vent", F.col("wind_speed_10m") / 3.6))

stats = (hist.groupBy("country", "city", "month")
         .agg(F.round(F.stddev("temperature_2m"), 2).alias("temp_std"),
              F.min("temperature_2m").alias("temp_min"),
              F.max("temperature_2m").alias("temp_max"),
              F.percentile_approx("temperature_2m", [0.25, 0.5, 0.75], 10000).alias("tq"),
              F.round(F.stddev("vent"), 2).alias("wind_std"),
              F.round(F.min("vent"), 2).alias("wind_min"),
              F.round(F.max("vent"), 2).alias("wind_max"),
              F.percentile_approx("vent", [0.25, 0.5, 0.75], 10000).alias("vq"))
         .select("country", "city", "month", "temp_std", "temp_min", "temp_max",
                 F.col("tq")[0].alias("temp_q25"), F.col("tq")[1].alias("temp_median"), F.col("tq")[2].alias("temp_q75"),
                 "wind_std", "wind_min", "wind_max",
                 F.round(F.col("vq")[0], 2).alias("wind_q25"), F.round(F.col("vq")[1], 2).alias("wind_median"),
                 F.round(F.col("vq")[2], 2).alias("wind_q75")))

realiste = (F.col("temp_min").between(-50, 60) & F.col("temp_max").between(-50, 60)
            & F.col("wind_min").between(0, 60) & F.col("wind_max").between(0, 60))

enrichi = (profils.join(stats, ["country", "city", "month"], "left")
           .join(nb_mois, ["country", "city"])
           .withColumn("profil_complet", F.col("mois_presents") == 12)
           .withColumn("valeurs_realistes", F.coalesce(realiste, F.lit(False)))
           .drop("mois_presents")
           .orderBy("country", "city", "month"))

print("=== Valeurs hors limites (-50/+60 °C, 0/60 m/s) ===")
enrichi.where(~F.col("valeurs_realistes")).select("country", "city", "month", "temp_min", "temp_max", "wind_max").show()

enrichi.select("country", "city", "month", "temp_mean", "temp_std", "temp_q25", "temp_median", "temp_q75",
               "wind_mean", "wind_std", "alert_probability", "profil_complet", "valeurs_realistes").show(100)

annee = date.today().year
client = client_hdfs()
par_ville = defaultdict(list)
for texte in enrichi.toJSON().collect():
    p = json.loads(texte)
    p["annee"] = annee
    par_ville[(p["country"], p["city"])].append(p)

for (pays, ville), lignes in par_ville.items():
    chemin = f"{RACINE}/{pays}/{ville}/seasonal_profile_enriched/{annee}/profile.json"
    ecrire_lignes(client, chemin, lignes, ajout=False)
    print(f"{len(lignes)} mois -> {chemin}")
