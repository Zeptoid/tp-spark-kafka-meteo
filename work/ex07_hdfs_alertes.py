import json
from collections import defaultdict

from kafka import KafkaConsumer

from meteo import KAFKA, RACINE, client_hdfs, ecrire_lignes

consumer = KafkaConsumer("weather_transformed",
                         bootstrap_servers=KAFKA,
                         group_id="hdfs-alertes",
                         auto_offset_reset="earliest",
                         enable_auto_commit=False,
                         value_deserializer=lambda v: json.loads(v.decode("utf-8")))
client = client_hdfs()
print("en attente des messages de weather_transformed...")

try:
    while True:
        lot = consumer.poll(timeout_ms=5000, max_records=500)
        if not lot:
            continue
        par_ville = defaultdict(list)
        for messages in lot.values():
            for m in messages:
                if m.value.get("city") and m.value.get("country"):
                    par_ville[(m.value["country"], m.value["city"])].append(m.value)
        for (pays, ville), alertes in par_ville.items():
            chemin = f"{RACINE}/{pays}/{ville}/alerts.json"
            ecrire_lignes(client, chemin, alertes)
            print(f"{len(alertes)} ligne(s) -> {chemin}", flush=True)
        consumer.commit()
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
