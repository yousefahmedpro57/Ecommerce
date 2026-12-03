import json
import os
from datetime import datetime, timedelta

import pandas as pd
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

API = "http://mock-api:8000"
LIMIT = 2000


def get_engine():
    url = URL.create(
        "mssql+pyodbc",
        username="sa",
        password=os.environ["MSSQL_SA_PASSWORD"],
        host="sqlserver",
        port=1433,
        database="ecommerce_dw",
        query={"driver": "ODBC Driver 18 for SQL Server", "TrustServerCertificate": "yes"},
    )
    return create_engine(url, fast_executemany=True)


def ensure_watermark_table(engine):
    with engine.begin() as conn:
        conn.execute(text("""
            IF OBJECT_ID('bronze.etl_watermark','U') IS NULL
            CREATE TABLE bronze.etl_watermark (
                source NVARCHAR(100) PRIMARY KEY,
                last_updated_at NVARCHAR(50)
            )"""))


def get_watermark(engine, source):
    with engine.begin() as conn:
        row = conn.execute(
            text("SELECT last_updated_at FROM bronze.etl_watermark WHERE source=:s"),
            {"s": source},
        ).fetchone()
    return row[0] if row else None


def set_watermark(engine, source, value):
    with engine.begin() as conn:
        conn.execute(text("""
            MERGE bronze.etl_watermark AS t
            USING (SELECT :s AS source, :v AS v) AS s ON t.source = s.source
            WHEN MATCHED THEN UPDATE SET last_updated_at = s.v
            WHEN NOT MATCHED THEN INSERT (source, last_updated_at) VALUES (s.source, s.v);"""),
            {"s": source, "v": value})


def extract_endpoint(endpoint, table):
    engine = get_engine()
    ensure_watermark_table(engine)
    since = get_watermark(engine, endpoint)
    loaded_at = datetime.utcnow()
    page, total_rows, max_updated = 1, 0, since

    while True:
        params = {"page": page, "limit": LIMIT}
        if since:
            params["updated_since"] = since
        resp = requests.get(f"{API}/{endpoint}", params=params, timeout=120)
        resp.raise_for_status()
        data = resp.json()["data"]
        if not data:
            break

        df = pd.DataFrame(data).astype(str)
        df["_loaded_at"] = loaded_at
        df["_raw_json"] = [json.dumps(r, default=str) for r in data]
        df.to_sql(table, engine, schema="bronze", if_exists="append", index=False, chunksize=500)

        batch_max = max(r["updated_at"] for r in data)
        if max_updated is None or batch_max > max_updated:
            max_updated = batch_max
        total_rows += len(data)
        page += 1

    if max_updated and max_updated != since:
        set_watermark(engine, endpoint, max_updated)
    print(f"{endpoint}: loaded {total_rows} rows, watermark={max_updated}")


default_args = {"owner": "yousef", "retries": 3, "retry_delay": timedelta(minutes=1)}

with DAG(
    dag_id="dag_02_bronze_api",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["bronze", "api"],
) as dag:
    c = PythonOperator(task_id="extract_customers", python_callable=extract_endpoint,
                       op_kwargs={"endpoint": "customers", "table": "api_customers"})
    o = PythonOperator(task_id="extract_orders", python_callable=extract_endpoint,
                       op_kwargs={"endpoint": "orders", "table": "api_orders"})
    c >> o
