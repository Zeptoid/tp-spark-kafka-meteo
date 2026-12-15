import sys
from datetime import datetime

from kafka import KafkaConsumer

from meteo import KAFKA

if len(sys.argv) < 2:
    print("usage : python ex02_consommateur.py <topic> [--debut]")
    sys.exit(1)

topic = sys.argv[1]
depart = "earliest" if "--debut" in sys.argv else "latest"

consumer = KafkaConsumer(topic, bootstrap_servers=KAFKA, auto_offset_reset=depart)
print(f"écoute de {topic}... (Ctrl+C pour arrêter)")

try:
    for m in consumer:
        heure = datetime.fromtimestamp(m.timestamp / 1000).strftime("%H:%M:%S")
        print(f"[{heure}] p{m.partition} #{m.offset} {m.value.decode('utf-8')}", flush=True)
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
