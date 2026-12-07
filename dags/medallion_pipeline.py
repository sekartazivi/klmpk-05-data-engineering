"""DAG medallion: bronze -> silver -> quality -> gold -> warehouse -> ML."""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from checks.quality import run_checks
from ml.train_anomaly import run as train_anomaly
from transform.bronze_to_silver import run as bronze_to_silver
from transform.load_warehouse import run as load_warehouse
from transform.silver_to_gold import run as silver_to_gold

default_args = {
    "owner": "kelompok-5",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="medallion_pipeline",
    description="Bronze-Silver-Gold pipeline dari event aplikasi UTS Sistem Terdistribusi",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["uts", "medallion", "data-engineering"],
) as dag:
    t_bronze_silver = PythonOperator(task_id="bronze_to_silver", python_callable=bronze_to_silver)
    t_quality = PythonOperator(task_id="quality_checks", python_callable=run_checks)
    t_silver_gold = PythonOperator(task_id="silver_to_gold", python_callable=silver_to_gold)
    t_warehouse = PythonOperator(task_id="load_warehouse", python_callable=load_warehouse)
    t_ml = PythonOperator(task_id="ml_anomaly", python_callable=train_anomaly)

    t_bronze_silver >> t_quality >> t_silver_gold >> t_warehouse >> t_ml
