from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime


POSTGRES_CONN_ID = "postgres"

def ping():
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    
    return hook.get_first("SELECT 1;")[0]

with DAG(
    dag_id="test_pg_connection",
    start_date=datetime(2024, 1, 1),
    schedule=None,  
    catchup=False,
    tags=["test","postgres"],
) as dag:
    PythonOperator(
        task_id="select_1",
        python_callable=ping,
    )

