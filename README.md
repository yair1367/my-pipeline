# Transaction Streaming Pipeline — Kafka Environment

Local Docker + Python environment for the Kafka streaming layer.

## Architecture (Current Phase: Kafka Layer)

1. **Your Transaction Simulator** (`streaming/simulator/trans_sim.py` + `producer.py`) → publishes JSON events to `localhost:9092` (`transactions.raw`).
2. **Apache Kafka (KRaft)** + **Postgres** + **Apache Airflow** in a single root `docker-compose.yml`.
3. **Kafka UI** at `http://localhost:8080` to inspect messages, partitions, and consumer lag.
4. **Airflow UI** at `http://localhost:8081` (`airflow/dags/`).

*(Next phases: Kafka → Databricks Bronze Delta consumer and Databricks Serverless Spark Silver/Gold job.)*

## Quickstart

### 1. Start All Services (Kafka, Kafka UI, Postgres, Airflow)

```powershell
docker compose up -d
```

Or start just a subset:

```powershell
# Airflow + Postgres only (no Kafka)
docker compose up -d airflow-webserver airflow-scheduler

# Kafka + Postgres only (no Airflow)
docker compose up -d kafka kafka-ui postgres
```

- Kafka broker (for local Python scripts): `localhost:9092`
- Kafka broker (for Docker containers): `kafka:29092`
- Kafka UI: `http://localhost:8080`
- Postgres (for local Python scripts / DB editors): `localhost:5433`
- Airflow UI: `http://localhost:8081`

### 2. Activate the Python Virtual Environment

```powershell
.\.venv\Scripts\Activate.ps1
```

Or run your simulator and consumer directly with `uv`:

```powershell
uv run python streaming/simulator/trans_sim.py
uv run python streaming/simulator/consumer.py
```

## Installed Python Packages

| Package | Purpose |
| --- | --- |
| `confluent-kafka` | High-performance C-backed Kafka producer/consumer client |
| `kafka-python-ng` | Pure-Python Kafka client alternative (`KafkaProducer` / `KafkaConsumer`) |
| `faker` | Synthetic transaction field generation (merchants, users, amounts, etc.) |
| `pydantic` | Transaction schema validation & JSON serialization |
| `python-dotenv` | Load Kafka settings from `.env` |
