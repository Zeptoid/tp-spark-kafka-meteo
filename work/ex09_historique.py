import argparse
import json
from datetime import date, timedelta

import requests
from kafka import KafkaProducer

from meteo import KAFKA, geocoder

VARIABLES = ["temperature_2m", "precipitation", "weather_code", "wind_speed_10m", "wind_gusts_10m"]

parser = argparse.ArgumentParser()
parser.add_argument("ville")
parser.add_argument("pays")
parser.add_argument("--annees", type=int, default=10)
args = parser.parse_args()

lieu = geocoder(args.ville, args.pays)

# années complètes jusqu'à la fin du mois dernier (l'archive a quelques jours de retard)
premier = date.today().replace(day=1)
fin = premier - timedelta(days=1)
debut = premier.replace(year=premier.year - args.annees)
print(f"{lieu['name']} ({lieu['country']}) du {debut} au {fin}...")

r = requests.get("https://archive-api.open-meteo.com/v1/archive",
                 params={"latitude": lieu["latitude"], "longitude": lieu["longitude"],
                         "start_date": debut.isoformat(), "end_date": fin.isoformat(),
                         "hourly": ",".join(VARIABLES), "timezone": lieu["timezone"]},
                 timeout=300)
r.raise_for_status()
data = r.json()
heures = data["hourly"]

producer = KafkaProducer(bootstrap_servers=KAFKA, linger_ms=50, batch_size=256 * 1024,
                         key_serializer=lambda k: k.encode("utf-8"),
                         value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"))

for i, t in enumerate(heures["time"]):
    ligne = {"city": lieu["name"], "country": lieu["country"],
             "latitude": data["latitude"], "longitude": data["longitude"],
             "timezone": data["timezone"], "time": t}
    for v in VARIABLES:
        ligne[v] = heures[v][i]
    producer.send("weather_history_raw", key=lieu["name"], value=ligne)

producer.flush()
print(len(heures["time"]), "heures envoyées dans weather_history_raw")
