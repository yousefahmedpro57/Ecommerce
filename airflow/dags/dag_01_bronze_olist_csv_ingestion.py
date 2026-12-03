import os
from datetime import datetime, timedelta

import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

RAW_DIR = "/opt/airflow/data/raw"

FILES = {
    "olist_customers_dataset.csv": "olist_customers",
    "olist_geolocation_dataset.csv": "olist_geolocation",
    "olist_order_items_dataset.csv": "olist_order_items",
    "olist_order_payments_dataset.csv": "olist_order_payments",
    "olist_order_reviews_dataset.csv": "olist_order_reviews",
    "olist_orders_dataset.csv": "olist_orders",
    "olist_products_dataset.csv": "olist_products",
    "olist_sellers_dataset.csv": "olist_sellers",
    "product_category_name_translation.csv": "product_category_translation",
}


def get_engine(database="ecommerce_dw"):
    url = URL.create(
        "mssql+pyodbc",
        username="sa",
        password=os.environ["MSSQL_SA_PASSWORD"],
        host="sqlserver",
        port=1433,
        database=database,
        query={
            "driver": "ODBC Driver 18 for SQL Server",
            "TrustServerCertificate": "yes",
        },
    )
    return create_engine(url, fast_executemany=True)


def load_csv_to_bronze(file_name, table_name, chunksize=10000):
    path = os.path.join(RAW_DIR, file_name)
    engine = get_engine()
    loaded_at = datetime.utcnow()

    with engine.begin() as conn:
        conn.execute(text(
            f"IF OBJECT_ID('bronze.{table_name}', 'U') IS NOT NULL "
            f"TRUNCATE TABLE bronze.{table_name}"
        ))

    total = 0
    for chunk in pd.read_csv(path, dtype=str, chunksize=chunksize, keep_default_na=False):
        chunk["_loaded_at"] = loaded_at
        chunk["_source_file"] = file_name
        chunk.to_sql(
            table_name,
            engine,
            schema="bronze",
            if_exists="append",
            index=False,
            chunksize=1000,
        )
        total += len(chunk)
    print(f"Loaded {total} rows into bronze.{table_name}")


default_args = {
    "owner": "yousef",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="dag_01_bronze_olist",
    description="Load Olist CSV files into bronze schema",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["bronze", "olist"],
) as dag:
    for file_name, table_name in FILES.items():
        PythonOperator(
            task_id=f"load_{table_name}",
            python_callable=load_csv_to_bronze,
            op_kwargs={"file_name": file_name, "table_name": table_name},
        )
