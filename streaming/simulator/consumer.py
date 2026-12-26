import json
import os
import psycopg
from dotenv import load_dotenv
from kafka import KafkaConsumer

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "transactions.raw")
CLIENT_ID = os.getenv("KAFKA_CLIENT_ID", "tx-simulator")
GROUP_ID = os.getenv("KAFKA_CONSUMER_GROUP") or None

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres")
POSTGRES_DB = os.getenv("POSTGRES_DB", "transactions")

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS transactions (
    tx_id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    amount NUMERIC(12, 2) NOT NULL,
    kafka_partition INTEGER,
    kafka_offset BIGINT,
    ingested_at TIMESTAMPTZ DEFAULT NOW()
);
"""

INSERT_TX_SQL = """
INSERT INTO transactions (tx_id, user_id, amount, kafka_partition, kafka_offset)
VALUES (%s, %s, %s, %s, %s)
ON CONFLICT (tx_id) DO NOTHING;
"""


def get_db_connection() -> psycopg.Connection:
    return psycopg.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
        dbname=POSTGRES_DB,
    )


def init_db(conn: psycopg.Connection) -> None:
    with conn.cursor() as cur:
        cur.execute(CREATE_TABLE_SQL)
    conn.commit()


def insert_transaction(
    conn: psycopg.Connection,
    tx_id: str,
    user_id: str,
    amount: float,
    partition: int,
    offset: int) -> None:
    with conn.cursor() as cur:
        cur.execute(INSERT_TX_SQL, (tx_id, user_id, amount, partition, offset))
    conn.commit()


def consume_events(consumer: KafkaConsumer, conn: psycopg.Connection) -> None:
    for raw in consumer:
        key = raw.key.decode("utf-8") if raw.key else None
        value = json.loads(raw.value.decode("utf-8"))

        tx_id = value.get("tx_id") or f"{raw.topic}-{raw.partition}-{raw.offset}"
        insert_transaction(
            conn,
            tx_id=tx_id,
            user_id=value["user_id"],
            amount=value["amount"],
            partition=raw.partition,
            offset=raw.offset,
        )
        print(
            f"Inserted from {raw.topic} [partition {raw.partition}] "
            f"@ offset {raw.offset} | key={key} | value={value}"
        )


def main() -> None:
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        client_id=CLIENT_ID,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
    )
    conn = get_db_connection()
    try:
        init_db(conn)
        consume_events(consumer, conn)
    except KeyboardInterrupt:
        print("Shutting down consumer...")
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()