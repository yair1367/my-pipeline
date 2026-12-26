from datetime import datetime
import os
import psycopg2
import requests
from airflow.decorators import dag, task


@dag(
    dag_id="test_connections",
    description="Smoke-test connectivity to Postgres and Databricks",
    schedule=None,  # Manual trigger on demand (change to "@daily" if you want it scheduled)
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["test", "smoke-test", "postgres", "kafka", "databricks"],
)
def test_connections():
    @task
    def test_postgres_connection() -> dict:
        host = os.getenv("POSTGRES_HOST", "postgres")
        port = int(os.getenv("POSTGRES_PORT", "5432"))
        user = os.getenv("POSTGRES_USER", "postgres")
        password = os.getenv("POSTGRES_PASSWORD", "postgres")
        dbname = os.getenv("POSTGRES_DB", "transactions")

        with psycopg2.connect(
            host=host,
            port=port,
            user=user,
            password=password,
            dbname=dbname,
            connect_timeout=5,
        ) as conn, conn.cursor() as cur:
            cur.execute("SELECT current_database(), current_user, NOW();")
            db_name, db_user, server_time = cur.fetchone()

            cur.execute("SELECT to_regclass('public.transactions');")
            table_exists = cur.fetchone()[0] is not None
            row_count = None
            if table_exists:
                cur.execute("SELECT COUNT(*) FROM transactions;")
                row_count = cur.fetchone()[0]

        result = {
            "host": f"{host}:{port}",
            "database": db_name,
            "user": db_user,
            "server_time": str(server_time),
            "transactions_table_exists": table_exists,
            "transactions_row_count": row_count,
        }
        print(f"Postgres OK: {result}")
        return result

    @task
    def test_databricks_connection() -> dict:
        host = os.getenv("DATABRICKS_HOST", "").rstrip("/")
        token = os.getenv("DATABRICKS_TOKEN", "")
        #app_name = os.getenv("DATABRICKS_APP_NAME", "").strip()

        if not host or not token:
            raise ValueError(
                "Missing DATABRICKS_HOST or DATABRICKS_TOKEN. "
                "Add them to your root .env file and recreate the Airflow containers."
            )

        if not host.startswith("http://") and not host.startswith("https://"):
            host = f"https://{host}"

        headers = {"Authorization": f"Bearer {token}"}

        # 1. Verify workspace authentication
        me_resp = requests.get(
            f"{host}/api/2.0/preview/scim/v2/Me",
            headers=headers,
            timeout=15,
        )
        me_resp.raise_for_status()
        me = me_resp.json()
        result = {
            "host": host,
            "authenticated_user": me.get("userName"),
            "active": me.get("active"),
        }

        print(f"Databricks OK: {result}")
        return result

    @task
    def test_summary(pg: dict, dbx: dict) -> None:
        print("All pipeline connectivity checks passed!")
        print(f"  Postgres   -> {pg}")
        print(f"  Databricks -> {dbx}")

    pg_res = test_postgres_connection()
    dbx_res = test_databricks_connection()
    test_summary(pg_res, dbx_res)


test_connections()
