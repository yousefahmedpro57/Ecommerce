import os
import re
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

SQL_DIR = "/opt/airflow/sql/silver"


def run_sql_file(file_name):
    url = URL.create(
        "mssql+pyodbc", username="sa", password=os.environ["MSSQL_SA_PASSWORD"],
        host="sqlserver", port=1433, database="ecommerce_dw",
        query={"driver": "ODBC Driver 18 for SQL Server", "TrustServerCertificate": "yes"},
    )
    engine = create_engine(url)
    with open(os.path.join(SQL_DIR, file_name)) as f:
        sql = f.read()
    with engine.begin() as conn:
        for stmt in [s.strip() for s in re.split(r"\n\s*GO\s*\n", sql) if s.strip()]:
            conn.exec_driver_sql(stmt)
    print(f"Executed {file_name}")


with DAG(
    dag_id="dag_04_silver",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args={"owner": "yousef", "retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["silver"],
) as dag:
    t1 = PythonOperator(task_id="silver_customers", python_callable=run_sql_file,
                        op_kwargs={"file_name": "01_clean_customers_union.sql"})
    t2 = PythonOperator(task_id="silver_api_orders", python_callable=run_sql_file,
                        op_kwargs={"file_name": "02_clean_api_orders_and_quarantine.sql"})
    t3 = PythonOperator(task_id="silver_olist_orders", python_callable=run_sql_file,
                        op_kwargs={"file_name": "03_clean_olist_orders.sql"})
    t4 = PythonOperator(task_id="silver_olist_items_payments", python_callable=run_sql_file,
                        op_kwargs={"file_name": "04_clean_olist_items_and_payments.sql"})
    t5 = PythonOperator(task_id="silver_products_fx", python_callable=run_sql_file,
                        op_kwargs={"file_name": "05_clean_products_and_fx_rates.sql"})
    t1 >> t2 >> t3 >> t4 >> t5
