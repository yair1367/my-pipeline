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
