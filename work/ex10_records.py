import json

from kafka import KafkaProducer
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from meteo import KAFKA, HDFS, RACINE, SCHEMA_HISTORIQUE, client_hdfs, ecrire_lignes

spark = SparkSession.builder.appName("ex10_records").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

hist = (spark.read.schema(SCHEMA_HISTORIQUE).json(f"{HDFS}{RACINE}/*/*/weather_history_raw")
        .withColumn("ts", F.to_timestamp("time", "yyyy-MM-dd'T'HH:mm")))

jours = (hist.groupBy("country", "city", F.to_date("ts").alias("jour"))
         .agg(F.max("temperature_2m").alias("tmax"), F.min("temperature_2m").alias("tmin")))

mois = (hist.groupBy("country", "city", F.date_format("ts", "yyyy-MM").alias("mois"))
        .agg(F.round(F.sum("precipitation"), 1).alias("pluie")))

chaleur_froid = (jours.groupBy("country", "city")
                 .agg(F.max_by("jour", "tmax").alias("jour_plus_chaud"),
                      F.max("tmax").alias("temperature_max"),
                      F.min_by("jour", "tmin").alias("jour_plus_froid"),
                      F.min("tmin").alias("temperature_min")))

rafales = (hist.groupBy("country", "city")
           .agg(F.date_format(F.max_by("ts", "wind_gusts_10m"), "yyyy-MM-dd HH:mm").alias("rafale_date"),
                F.max("wind_gusts_10m").alias("rafale_max_kmh"),
                F.round(F.max("wind_gusts_10m") / 3.6, 1).alias("rafale_max_ms"),
                F.substring(F.min("time"), 1, 10).alias("debut_donnees"),
                F.substring(F.max("time"), 1, 10).alias("fin_donnees")))

pluie = (mois.groupBy("country", "city")
         .agg(F.max_by("mois", "pluie").alias("mois_plus_pluvieux"),
              F.max("pluie").alias("pluie_mois_mm")))

records = (chaleur_froid
           .join(rafales, ["country", "city"])
           .join(pluie, ["country", "city"])
           .orderBy("country", "city"))
records.show(truncate=False)

producer = KafkaProducer(bootstrap_servers=KAFKA,
                         key_serializer=lambda k: k.encode("utf-8"),
                         value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"))
client = client_hdfs()

for texte in records.toJSON().collect():
    r = json.loads(texte)
    producer.send("weather_records", key=r["city"], value=r)
    ecrire_lignes(client, f"{RACINE}/{r['country']}/{r['city']}/weather_records/records.json", [r], ajout=False)
    print("records envoyés :", r["country"], r["city"])

producer.flush()
