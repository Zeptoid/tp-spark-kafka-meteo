import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from meteo import KAFKA, CHECKPOINTS, SCHEMA_TRANSFORME

duree = sys.argv[1] if len(sys.argv) > 1 else "5 minutes"

spark = SparkSession.builder.appName("ex05_agregats").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = (spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", KAFKA)
      .option("subscribe", "weather_transformed")
      .option("startingOffsets", "latest")
      .load()
      .select(F.from_json(F.col("value").cast("string"), SCHEMA_TRANSFORME).alias("m"))
      .select("m.*"))

alerte_vent = F.when(F.col("wind_alert_level").isin("level_1", "level_2"), 1).otherwise(0)
alerte_chaleur = F.when(F.col("heat_alert_level").isin("level_1", "level_2"), 1).otherwise(0)

agregats = (df
            .withWatermark("event_time", "2 minutes")
            .groupBy(F.window("event_time", duree, "1 minute"), "country", "city")
            .agg(F.count("*").alias("nb_mesures"),
                 F.round(F.avg("temperature"), 2).alias("temp_moy"),
                 F.min("temperature").alias("temp_min"),
                 F.max("temperature").alias("temp_max"),
                 F.round(F.avg("windspeed"), 2).alias("vent_moy"),
                 F.sum(alerte_vent).alias("alertes_vent"),
                 F.sum(alerte_chaleur).alias("alertes_chaleur"))
            .withColumn("alertes_total", F.col("alertes_vent") + F.col("alertes_chaleur"))
            .select(F.col("window.start").alias("debut"), F.col("window.end").alias("fin"),
                    "country", "city", "nb_mesures", "temp_moy", "temp_min", "temp_max",
                    "vent_moy", "alertes_vent", "alertes_chaleur", "alertes_total"))

par_pays = (df
            .withWatermark("event_time", "2 minutes")
            .groupBy(F.window("event_time", duree, "1 minute"), "country")
            .agg(F.sum(alerte_vent + alerte_chaleur).alias("alertes_total"),
                 F.approx_count_distinct("city").alias("nb_villes"))
            .select(F.col("window.start").alias("debut"), "country", "nb_villes", "alertes_total"))

(agregats
 .select(F.col("city").alias("key"), F.to_json(F.struct("*")).alias("value"))
 .writeStream.format("kafka")
 .outputMode("update")
 .option("kafka.bootstrap.servers", KAFKA)
 .option("topic", "weather_aggregates")
 .option("checkpointLocation", f"{CHECKPOINTS}/ex05")
 .start())

(agregats.writeStream.format("console")
 .outputMode("update")
 .option("truncate", False)
 .trigger(processingTime="30 seconds")
 .start())

(par_pays.writeStream.format("console")
 .outputMode("update")
 .option("truncate", False)
 .trigger(processingTime="30 seconds")
 .start())

spark.streams.awaitAnyTermination()
