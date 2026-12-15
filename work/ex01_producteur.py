import json

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from meteo import KAFKA

TOPICS = ["weather_stream", "weather_transformed", "weather_aggregates",
          "weather_history_raw", "weather_records", "weather_anomalies"]

admin = KafkaAdminClient(bootstrap_servers=KAFKA)
for nom in TOPICS:
    try:
        admin.create_topics([NewTopic(nom, num_partitions=1, replication_factor=1)])
        print("topic créé :", nom)
    except TopicAlreadyExistsError:
        print("topic déjà présent :", nom)
admin.close()

producer = KafkaProducer(bootstrap_servers=KAFKA,
                         value_serializer=lambda v: json.dumps(v).encode("utf-8"))
producer.send("weather_stream", {"msg": "Hello Kafka"})
producer.flush()
print("message envoyé dans weather_stream")
