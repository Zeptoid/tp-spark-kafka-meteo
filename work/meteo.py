import json

import requests
from hdfs import InsecureClient

KAFKA = "kafka:9092"
HDFS = "hdfs://namenode:9000"
WEBHDFS = "http://namenode:9870"
RACINE = "/hdfs-data"
CHECKPOINTS = "/home/jovyan/work/checkpoints"

SCHEMA_TRANSFORME = """
    event_time TIMESTAMP, measure_time TIMESTAMP, city STRING, country STRING,
    latitude DOUBLE, longitude DOUBLE, temperature DOUBLE, windspeed DOUBLE, windgusts DOUBLE,
    wind_direction DOUBLE, humidity DOUBLE, precipitation DOUBLE, weather_code INT,
    wind_alert_level STRING, heat_alert_level STRING
"""

SCHEMA_HISTORIQUE = """
    city STRING, country STRING, latitude DOUBLE, longitude DOUBLE, timezone STRING, time STRING,
    temperature_2m DOUBLE, precipitation DOUBLE, weather_code INT,
    wind_speed_10m DOUBLE, wind_gusts_10m DOUBLE
"""


def geocoder(ville, pays):
    r = requests.get("https://geocoding-api.open-meteo.com/v1/search",
                     params={"name": ville, "count": 20, "language": "fr", "format": "json"},
                     timeout=10)
    r.raise_for_status()
    for lieu in r.json().get("results", []):
        if pays.lower() in (lieu.get("country", "").lower(), lieu.get("country_code", "").lower()):
            return lieu
    raise SystemExit(f"{ville} ({pays}) introuvable dans l'API de géocodage")


def client_hdfs():
    return InsecureClient(WEBHDFS, user="root")


def ecrire_lignes(client, chemin, lignes, ajout=True):
    texte = "".join(json.dumps(l, ensure_ascii=False) + "\n" for l in lignes)
    if ajout and client.status(chemin, strict=False):
        client.write(chemin, texte, encoding="utf-8", append=True)
    else:
        client.write(chemin, texte, encoding="utf-8", overwrite=True, replication=1)


def lire_lignes(client, chemin):
    with client.read(chemin, encoding="utf-8") as f:
        return [json.loads(l) for l in f.read().splitlines() if l.strip()]


CODES_METEO = {
    0: "Ciel dégagé", 1: "Peu nuageux", 2: "Partiellement nuageux", 3: "Couvert",
    45: "Brouillard", 48: "Brouillard givrant",
    51: "Bruine légère", 53: "Bruine", 55: "Bruine dense", 56: "Bruine verglaçante", 57: "Bruine verglaçante",
    61: "Pluie faible", 63: "Pluie", 65: "Pluie forte", 66: "Pluie verglaçante", 67: "Pluie verglaçante",
    71: "Neige faible", 73: "Neige", 75: "Neige forte", 77: "Grains de neige",
    80: "Averses faibles", 81: "Averses", 82: "Averses violentes", 85: "Averses de neige", 86: "Averses de neige",
    95: "Orage", 96: "Orage avec grêle", 99: "Orage avec grêle",
}
