import os, re
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from sqlalchemy import create_engine
from sqlalchemy.engine import URL

SQL_DIR = "/opt/airflow/sql/gold"

def run_sql_file(file_name):
    url = URL.create("mssql+pyodbc", username="sa", password=os.environ["MSSQL_SA_PASSWORD"],
        host="sqlserver", port=1433, database="ecommerce_dw",
        query={"driver": "ODBC Driver 18 for SQL Server", "TrustServerCertificate": "yes"})
    engine = create_engine(url)
    sql = open(os.path.join(SQL_DIR, file_name)).read()
    with engine.begin() as conn:
        for stmt in [s.strip() for s in re.split(r"\n\s*GO\s*\n", sql) if s.strip()]:
            conn.exec_driver_sql(stmt)

with DAG(dag_id="dag_05_gold", start_date=datetime(2026,1,1), schedule=None, catchup=False,
         default_args={"owner":"yousef","retries":1,"retry_delay":timedelta(minutes=1)},
         tags=["gold"]) as dag:
    d = PythonOperator(task_id="gold_dims", python_callable=run_sql_file,
                       op_kwargs={"file_name":"01_build_gold_dimensions.sql"})
    f = PythonOperator(task_id="gold_fact_orders", python_callable=run_sql_file,
                       op_kwargs={"file_name":"02_build_fact_orders_with_fx.sql"})
    d >> f
