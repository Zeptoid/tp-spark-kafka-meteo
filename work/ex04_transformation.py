from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from meteo import KAFKA, CHECKPOINTS

spark = SparkSession.builder.appName("ex04_transformation").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = """
    city STRING, country STRING, latitude DOUBLE, longitude DOUBLE,
    current STRUCT<time: STRING, temperature_2m: DOUBLE, relative_humidity_2m: DOUBLE,
                   precipitation: DOUBLE, weather_code: INT, wind_speed_10m: DOUBLE,
                   wind_direction_10m: DOUBLE, wind_gusts_10m: DOUBLE>
"""

brut = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", "weather_stream")
        .option("startingOffsets", "earliest")
        .load())

# les messages qui ne viennent pas de current_weather (ex : Hello Kafka) n'ont pas de champ current
meteo = (brut
         .select(F.col("timestamp").alias("event_time"),
                 F.from_json(F.col("value").cast("string"), schema).alias("m"))
         .where(F.col("m.current.temperature_2m").isNotNull())
         .select("event_time",
                 F.to_timestamp("m.current.time", "yyyy-MM-dd'T'HH:mm").alias("measure_time"),
                 "m.city", "m.country", "m.latitude", "m.longitude",
                 F.col("m.current.temperature_2m").alias("temperature"),
                 # l'API donne le vent en km/h, les seuils sont en m/s
                 F.round(F.col("m.current.wind_speed_10m") / 3.6, 2).alias("windspeed"),
                 F.round(F.col("m.current.wind_gusts_10m") / 3.6, 2).alias("windgusts"),
                 F.col("m.current.wind_direction_10m").alias("wind_direction"),
                 F.col("m.current.relative_humidity_2m").alias("humidity"),
                 F.col("m.current.precipitation").alias("precipitation"),
                 F.col("m.current.weather_code").alias("weather_code")))

transforme = (meteo
              .withColumn("wind_alert_level",
                          F.when(F.col("windspeed") > 20, "level_2")
                           .when(F.col("windspeed") >= 10, "level_1")
                           .otherwise("level_0"))
              .withColumn("heat_alert_level",
                          F.when(F.col("temperature") > 35, "level_2")
                           .when(F.col("temperature") >= 25, "level_1")
                           .otherwise("level_0")))

vers_kafka = (transforme
              .select(F.col("city").alias("key"), F.to_json(F.struct("*")).alias("value"))
              .writeStream.format("kafka")
              .option("kafka.bootstrap.servers", KAFKA)
              .option("topic", "weather_transformed")
              .option("checkpointLocation", f"{CHECKPOINTS}/ex04")
              .start())

console = (transforme
           .select("event_time", "city", "country", "temperature", "windspeed",
                   "wind_alert_level", "heat_alert_level")
           .writeStream.format("console")
           .option("truncate", False)
           .start())

spark.streams.awaitAnyTermination()
