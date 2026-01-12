import json
from confluent_kafka import Producer

class KafkaJsonProducer:
    def __init__(self, bootstrap: str):
        self.producer = Producer({"bootstrap.servers": bootstrap})

    def send(self, topic: str, payload: dict):
        self.producer.produce(topic, json.dumps(payload).encode("utf-8"))
        self.producer.poll(0)

    def flush(self):
        self.producer.flush(10)
