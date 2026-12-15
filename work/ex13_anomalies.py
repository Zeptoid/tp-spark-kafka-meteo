import argparse
import json
from collections import defaultdict

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from meteo import KAFKA, HDFS, RACINE, CHECKPOINTS, SCHEMA_TRANSFORME, client_hdfs, ecrire_lignes

parser = argparse.ArgumentParser()
parser.add_argument("--seuil-temp", type=float, default=5.0, help="écart en °C avec la moyenne du mois")
parser.add_argument("--seuil-proba", type=float, default=0.1, help="probabilité d'alerte jugée rare")
args = parser.parse_args()

spark = SparkSession.builder.appName("ex13_anomalies").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

profils = spark.read.json(f"{HDFS}{RACINE}/*/*/seasonal_profile_enriched/*/profile.json")
derniere = profils.agg(F.max("annee")).first()[0]
profils = (profils.where(F.col("annee") == derniere)
           .select("country", "city", "month", "temp_mean", "wind_mean", "wind_std", "alert_probability"))

flux = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", "weather_transformed")
        .option("startingOffsets", "earliest")
        .load()
        .select(F.from_json(F.col("value").cast("string"), SCHEMA_TRANSFORME).alias("m"))
        .select("m.*")
        .withColumn("month", F.month("event_time")))

j = flux.join(F.broadcast(profils), ["country", "city", "month"])

temperature = j.select(
    "city", "country", "event_time", F.lit("temperature").alias("variable"),
    F.col("temperature").alias("observed_value"),
    F.col("temp_mean").alias("expected_value"),
    F.when(F.col("temperature") - F.col("temp_mean") > args.seuil_temp, "heat_wave")
     .when(F.col("temp_mean") - F.col("temperature") > args.seuil_temp, "cold_wave")
     .alias("anomaly_type"))

vent = j.select(
    "city", "country", "event_time", F.lit("windspeed").alias("variable"),
    F.col("windspeed").alias("observed_value"),
    F.col("wind_mean").alias("expected_value"),
    F.when(F.col("windspeed") > F.col("wind_mean") + 2 * F.col("wind_std"), "strong_wind")
     .alias("anomaly_type"))

en_alerte = ((F.col("wind_alert_level") != "level_0") | (F.col("heat_alert_level") != "level_0")).cast("double")
alertes = (j.withColumn("alerte", en_alerte)
           .select("city", "country", "event_time", F.lit("alert").alias("variable"),
                   F.col("alerte").alias("observed_value"),
                   F.col("alert_probability").alias("expected_value"),
                   F.when((F.col("alerte") == 1) & (F.col("alert_probability") < args.seuil_proba), "rare_alert")
                    .when((F.col("alerte") == 0) & (F.col("alert_probability") > 1 - args.seuil_proba), "missing_alert")
                    .alias("anomaly_type")))

resultats = (temperature.unionByName(vent).unionByName(alertes)
             .withColumn("is_anomaly", F.col("anomaly_type").isNotNull()))

client = client_hdfs()


def publier(batch, batch_id):
    batch.persist()
    anomalies = batch.where("is_anomaly")
    lignes = [json.loads(t) for t in anomalies.toJSON().collect()]
    if lignes:
        (anomalies.select(F.col("city").alias("key"), F.to_json(F.struct(*anomalies.columns)).alias("value"))
         .write.format("kafka")
         .option("kafka.bootstrap.servers", KAFKA)
         .option("topic", "weather_anomalies")
         .save())
        fichiers = defaultdict(list)
        for a in lignes:
            annee, mois = a["event_time"][:4], a["event_time"][5:7]
            fichiers[f"{RACINE}/{a['country']}/{a['city']}/anomalies/{annee}/{mois}/anomalies.json"].append(a)
        for chemin, contenu in fichiers.items():
            ecrire_lignes(client, chemin, contenu)
        for a in lignes:
            print(f"{a['event_time']} {a['city']} {a['variable']} {a['observed_value']} "
                  f"(attendu {a['expected_value']}) -> {a['anomaly_type']}", flush=True)
    print(f"batch {batch_id} : {batch.count()} comparaisons, {len(lignes)} anomalie(s)", flush=True)
    batch.unpersist()


(resultats.writeStream
 .foreachBatch(publier)
 .option("checkpointLocation", f"{CHECKPOINTS}/ex13")
 .trigger(processingTime="30 seconds")
 .start()
 .awaitTermination())
