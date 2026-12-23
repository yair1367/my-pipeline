# Transaction Streaming Pipeline — Kafka Environment

Local Docker + Python environment for the Kafka streaming layer.

## Architecture (Current Phase: Kafka Layer)

1. **Your Transaction Simulator** (`src/simulator/producer.py`) → publishes JSON events to `localhost:9092` (`transactions.raw`).
2. **Apache Kafka (KRaft)** in Docker (no ZooKeeper) + automatic topic creation (`transactions.raw`, 3 partitions).
3. **Kafka UI** at `http://localhost:8080` to inspect messages, partitions, and consumer lag.

*(Next phases: Kafka → Databricks Bronze Delta consumer, Docker Airflow stack, and Databricks Serverless Spark Silver/Gold job.)*

## Quickstart

### 1. Start Kafka & Kafka UI

```powershell
docker compose up -d
```

- Kafka broker (for local Python scripts): `localhost:9092`
- Kafka broker (for future Docker containers): `kafka:29092`
- Kafka UI: `http://localhost:8080`

### 2. Activate the Python Virtual Environment

```powershell
.\.venv\Scripts\Activate.ps1
```

Or run your simulator directly with `uv`:

```powershell
uv run python src/simulator/producer.py
```

## Installed Python Packages

| Package | Purpose |
| --- | --- |
| `confluent-kafka` | High-performance C-backed Kafka producer/consumer client |
| `kafka-python-ng` | Pure-Python Kafka client alternative (`KafkaProducer` / `KafkaConsumer`) |
| `faker` | Synthetic transaction field generation (merchants, users, amounts, etc.) |
| `pydantic` | Transaction schema validation & JSON serialization |
| `python-dotenv` | Load Kafka settings from `.env` |
