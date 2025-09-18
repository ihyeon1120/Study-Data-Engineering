# test.py
from datetime import timedelta
import pendulum  # ◀◀ 1. pendulum 임포트

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

def print_world() -> None:
    print("world")

with DAG(
    dag_id="hello_world",
    description="My First DAG",
    start_date=pendulum.datetime(2025, 9, 6, tz="Asia/Seoul"),  # ◀◀ 2. start_date 변경
    schedule="0 6 * * *",
    tags=["my_dags"],
    catchup=False,  # ◀◀ 과거 날짜에 대해 실행하지 않도록 설정 (강력 추천)
) as dag:

    t1 = BashOperator(
        task_id="print_hello",
        bash_command="echo Hello",
    )

    t2 = PythonOperator(
        task_id="print_world",
        python_callable=print_world,
    )

    t1 >> t2