"""Transaction simulator entry point.

Implement your Kafka transaction producer here.

Environment variables (loaded from .env via python-dotenv):
- KAFKA_BOOTSTRAP_SERVERS (default: localhost:9092)
- KAFKA_TOPIC (default: transactions.raw)
- KAFKA_CLIENT_ID (default: tx-simulator)

Installed Kafka & helper libraries in .venv:
- confluent-kafka (recommended) or kafka-python-ng
- faker (synthetic data generation)
- pydantic (event schema validation)
- python-dotenv (.env loading)
"""
import json
import os
from dotenv import load_dotenv
from kafka import KafkaProducer

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "transactions.raw")
CLIENT_ID = os.getenv("KAFKA_CLIENT_ID", "tx-simulator")




def produce_events(events: list[dict], producer) -> None:
    for event in events:
        future = producer.send(TOPIC, key=event["user_id"].encode("utf-8"), value=json.dumps(event).encode("utf-8"))
        record = future.get(timeout=10)
        print(f"Sent to {record.topic} [partition {record.partition}] @ offset {record.offset}")

def main(events: list[dict]):
    producer = KafkaProducer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            client_id = CLIENT_ID
        )
    try:
        produce_events(events, producer=producer)
    finally:
        producer.flush()
        producer.close()



if __name__ == "__main__":
    sample_events = [
        {"tx_id": "tx-001", "user_id": "u-42", "amount": 49.99},
    ]
    main(sample_events)