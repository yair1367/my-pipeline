import json
import os
from dotenv import load_dotenv
from kafka import KafkaConsumer

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "transactions.raw")
CLIENT_ID = os.getenv("KAFKA_CLIENT_ID", "tx-simulator")




def consume_events(consumer: KafkaConsumer) -> None:
    for raw in consumer:
        key = raw.key.decode("utf-8") if raw.key else None
        value = json.loads(raw.value.decode("utf-8"))
        print(
            f"Received from {raw.topic} [partition {raw.partition}] "
            f"@ offset {raw.offset} | key={key} | value={value}"
        )

def main():
    consumer = KafkaConsumer(
            TOPIC,
            bootstrap_servers=BOOTSTRAP_SERVERS,
            client_id = CLIENT_ID,
            auto_offset_reset="earliest",
            enable_auto_commit=True
        )
    try:
        
        consume_events(consumer)
    except KeyboardInterrupt:
        print("Shutting down consumer...")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()