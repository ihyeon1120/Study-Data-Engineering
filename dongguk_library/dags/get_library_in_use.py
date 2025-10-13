from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import pendulum
import sys

# include 폴더 인식
sys.path.append('/opt/airflow/dags/include')
from library_collector import fetch_and_store_library_data

local_tz = pendulum.timezone("Asia/Seoul")

with DAG(
    dag_id="library_data_to_postgres",
    description="동국대 도서관 열람실 현황을 1시간마다 PostgreSQL에 저장",
    schedule="0 * * * *",  # 매 정시마다
    start_date=datetime(2025, 10, 13, tzinfo=local_tz),
    catchup=False,
    default_args={
        "owner": "ihyeon",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["dgu", "library", "postgres", "hourly"],
) as dag:

    collect_task = PythonOperator(
        task_id="fetch_and_store_library_data",
        python_callable=fetch_and_store_library_data,
    )
