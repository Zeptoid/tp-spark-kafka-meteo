import json
import os
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone

from flask import Flask, jsonify, render_template
from hdfs.util import HdfsError
from kafka import KafkaConsumer, TopicPartition

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from meteo import KAFKA, RACINE, CODES_METEO, client_hdfs, lire_lignes

app = Flask(__name__)
client = client_hdfs()


def derniers(topic, n):
    consumer = KafkaConsumer(bootstrap_servers=KAFKA, consumer_timeout_ms=1500,
                             value_deserializer=lambda v: json.loads(v.decode("utf-8")))
    partitions = consumer.partitions_for_topic(topic)
    if not partitions:
        consumer.close()
        return []
    tps = [TopicPartition(topic, p) for p in partitions]
    consumer.assign(tps)
    fins = consumer.end_offsets(tps)
    total = 0
    for tp in tps:
        debut = max(0, fins[tp] - n)
        consumer.seek(tp, debut)
        total += fins[tp] - debut
    messages = []
    for m in consumer:
        messages.append(m.value)
        if len(messages) >= total:
            break
    consumer.close()
    return messages


def lister(chemin):
    try:
        return client.list(chemin)
    except HdfsError:
        return []


def villes():
    return [(pays, ville) for pays in lister(RACINE) for ville in lister(f"{RACINE}/{pays}")]


def profil(pays, ville):
    annees = lister(f"{RACINE}/{pays}/{ville}/seasonal_profile_enriched")
    if not annees:
        return []
    return lire_lignes(client, f"{RACINE}/{pays}/{ville}/seasonal_profile_enriched/{max(annees)}/profile.json")


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/temps_reel")
def temps_reel():
    dernier = {}
    for m in derniers("weather_transformed", 300):
        if m.get("city"):
            dernier[(m["country"], m["city"])] = m
    mois = datetime.now(timezone.utc).month
    resultat = []
    for (pays, ville), m in sorted(dernier.items()):
        normale = next((p for p in profil(pays, ville) if p["month"] == mois), None)
        if normale:
            m["temp_normale"] = normale["temp_mean"]
            m["vent_normal"] = normale["wind_mean"]
        m["meteo"] = CODES_METEO.get(m.get("weather_code"), "?")
        resultat.append(m)
    return jsonify(resultat)


@app.route("/api/logs")
def logs():
    series = defaultdict(list)
    niveaux = {"vent": Counter(), "chaleur": Counter()}
    codes = defaultdict(Counter)
    for pays, ville in villes():
        chemin = f"{RACINE}/{pays}/{ville}/alerts.json"
        if not client.status(chemin, strict=False):
            continue
        for a in lire_lignes(client, chemin):
            series[ville].append({"t": a["event_time"], "temperature": a["temperature"], "vent": a["windspeed"]})
            niveaux["vent"][a["wind_alert_level"]] += 1
            niveaux["chaleur"][a["heat_alert_level"]] += 1
            codes[pays][a["weather_code"]] += 1
    frequents = []
    for pays, c in sorted(codes.items()):
        code, nb = c.most_common(1)[0]
        frequents.append({"pays": pays, "code": code, "libelle": CODES_METEO.get(code, "?"),
                          "nb": nb, "total": sum(c.values())})
    return jsonify({"series": series, "niveaux": niveaux, "codes": frequents})


@app.route("/api/agregats")
def agregats():
    fenetres = {}
    for a in derniers("weather_aggregates", 300):
        fenetres[(a["debut"], a["city"])] = a
    return jsonify(sorted(fenetres.values(), key=lambda a: (a["debut"], a["city"]), reverse=True)[:40])


@app.route("/api/villes")
def liste_villes():
    return jsonify([{"pays": p, "ville": v} for p, v in villes()])


@app.route("/api/historique/<pays>/<ville>")
def historique(pays, ville):
    chemin = f"{RACINE}/{pays}/{ville}/weather_records/records.json"
    records = lire_lignes(client, chemin)[0] if client.status(chemin, strict=False) else None
    return jsonify({"records": records, "profil": profil(pays, ville)})


@app.route("/api/anomalies")
def anomalies():
    return jsonify(list(reversed(derniers("weather_anomalies", 100))))


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8050)
