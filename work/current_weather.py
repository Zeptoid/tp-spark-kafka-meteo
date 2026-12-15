import argparse
import json
import time

import requests
from kafka import KafkaProducer

from meteo import KAFKA, geocoder

VARIABLES = ("temperature_2m,relative_humidity_2m,precipitation,weather_code,"
             "wind_speed_10m,wind_direction_10m,wind_gusts_10m")

parser = argparse.ArgumentParser(description="Producteur météo Open-Meteo -> Kafka")
parser.add_argument("lat", type=float, nargs="?")
parser.add_argument("lon", type=float, nargs="?")
parser.add_argument("--ville")
parser.add_argument("--pays")
parser.add_argument("--intervalle", type=int, default=60, help="secondes entre deux appels")
parser.add_argument("--topic", default="weather_stream")
args = parser.parse_args()

ville = pays = None
if args.ville or args.pays:
    if not (args.ville and args.pays):
        parser.error("il faut --ville et --pays ensemble")
    lieu = geocoder(args.ville, args.pays)
    lat, lon = lieu["latitude"], lieu["longitude"]
    ville, pays = lieu["name"], lieu["country"]
    print(f"{ville}, {pays} -> {lat}, {lon}")
elif args.lat is not None and args.lon is not None:
    lat, lon = args.lat, args.lon
else:
    parser.error("donner une latitude et une longitude, ou --ville et --pays")

producer = KafkaProducer(bootstrap_servers=KAFKA,
                         key_serializer=lambda k: k.encode("utf-8"),
                         value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"))
cle = ville or f"{lat},{lon}"

while True:
    try:
        r = requests.get("https://api.open-meteo.com/v1/forecast",
                         params={"latitude": lat, "longitude": lon, "current": VARIABLES, "timezone": "GMT"},
                         timeout=10)
        r.raise_for_status()
        data = r.json()
        data["city"] = ville
        data["country"] = pays
        producer.send(args.topic, key=cle, value=data)
        producer.flush()
        c = data["current"]
        print(f"{c['time']} {cle} : {c['temperature_2m']} °C, vent {c['wind_speed_10m']} km/h", flush=True)
    except requests.RequestException as e:
        print("erreur API :", e, flush=True)
    time.sleep(args.intervalle)
