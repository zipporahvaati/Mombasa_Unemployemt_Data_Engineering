# dags/mombasa_unemployment_dag.py
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
from etl_mombasa_unemployment import run_etl

default_args = {
    'owner': 'zipporah',
    'depends_on_past': False,
    'start_date': datetime(2026, 2, 8),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'mombasa_unemployment_pipeline',
    default_args=default_args,
    description='ETL pipeline for unemployment data in Mombasa',
    schedule_interval='@daily',
    catchup=False
)

etl_task = PythonOperator(
    task_id='run_etl_task',
    python_callable=run_etl,
    dag=dag
)

etl_task
