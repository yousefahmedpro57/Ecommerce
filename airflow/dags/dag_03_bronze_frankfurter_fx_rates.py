import os
from datetime import datetime, timedelta

import pandas as pd
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

BASE = "https://api.frankfurter.dev/v1"
START, END = "2016-09-01", "2018-10-31"
SYMBOLS = "USD,EUR,EGP"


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


def load_fx():
    resp = requests.get(
        f"{BASE}/{START}..{END}",
        params={"base": "BRL", "symbols": SYMBOLS},
        timeout=60,
    )
    resp.raise_for_status()
    rates = resp.json()["rates"]

    rows = []
    for day, cur in rates.items():
        for code, value in cur.items():
            rows.append({"rate_date": day, "base": "BRL", "currency": code,
                         "rate": str(value)})
    df = pd.DataFrame(rows)
    df["_loaded_at"] = datetime.utcnow()

    engine = get_engine()
    with engine.begin() as conn:
        conn.execute(text(
            "IF OBJECT_ID('bronze.fx_rates','U') IS NOT NULL TRUNCATE TABLE bronze.fx_rates"))
    df.to_sql("fx_rates", engine, schema="bronze", if_exists="append",
              index=False, chunksize=500)
    print(f"Loaded {len(df)} fx rows, currencies={df['currency'].unique().tolist()}")


with DAG(
    dag_id="dag_03_bronze_fx",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args={"owner": "yousef", "retries": 3, "retry_delay": timedelta(minutes=1)},
    tags=["bronze", "api", "fx"],
) as dag:
    PythonOperator(task_id="load_fx_rates", python_callable=load_fx)
