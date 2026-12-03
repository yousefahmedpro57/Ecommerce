from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

def trigger(dag_id):
    return TriggerDagRunOperator(
        task_id=f"run_{dag_id}",
        trigger_dag_id=dag_id,
        wait_for_completion=True,
        poke_interval=10,
        reset_dag_run=True,
    )

with DAG(
    dag_id="dag_00_master",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args={"owner": "yousef", "retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["master"],
) as dag:
    bronze = [trigger("dag_01_bronze_olist"),
              trigger("dag_02_bronze_api"),
              trigger("dag_03_bronze_fx")]
    silver = trigger("dag_04_silver")
    gold = trigger("dag_05_gold")
    quality = trigger("dag_06_quality")

    bronze >> silver >> gold >> quality
