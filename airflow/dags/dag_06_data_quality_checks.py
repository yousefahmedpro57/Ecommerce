import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

CHECKS = {
    "fact_not_empty": "SELECT CASE WHEN COUNT(*) > 0 THEN 0 ELSE 1 END FROM gold.fact_orders",
    "no_null_customer_sk": "SELECT COUNT(*) FROM gold.fact_orders WHERE customer_sk IS NULL",
    "no_null_product_sk": "SELECT COUNT(*) FROM gold.fact_orders WHERE product_sk IS NULL",
    "no_negative_price": "SELECT COUNT(*) FROM gold.fact_orders WHERE price < 0",
    "no_null_usd": "SELECT COUNT(*) FROM gold.fact_orders WHERE total_usd IS NULL",
    "no_duplicate_customers": "SELECT COUNT(*) - COUNT(DISTINCT customer_key) FROM gold.dim_customer",
    "customers_over_50k": "SELECT CASE WHEN COUNT(*) > 50000 THEN 0 ELSE 1 END FROM gold.dim_customer",
}

def run_checks():
    url = URL.create("mssql+pyodbc", username="sa", password=os.environ["MSSQL_SA_PASSWORD"],
        host="sqlserver", port=1433, database="ecommerce_dw",
        query={"driver": "ODBC Driver 18 for SQL Server", "TrustServerCertificate": "yes"})
    engine = create_engine(url)
    failed = []
    with engine.connect() as conn:
        for name, sql in CHECKS.items():
            bad = conn.execute(text(sql)).scalar()
            print(f"{'PASS' if bad == 0 else 'FAIL'}  {name}  (violations={bad})")
            if bad != 0:
                failed.append(name)
    if failed:
        raise ValueError(f"Data quality failed: {failed}")

with DAG(dag_id="dag_06_quality", start_date=datetime(2026,1,1), schedule=None, catchup=False,
         default_args={"owner":"yousef","retries":0}, tags=["quality"]) as dag:
    PythonOperator(task_id="run_quality_checks", python_callable=run_checks)
