# dags/weather_dag.py

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

# 우리가 만든 함수를 import 합니다.
# include 폴더를 인식할 수 있도록 경로 설정을 해줘야 할 수도 있습니다.
# (Airflow 설정에 따라 필요 없을 수도 있음)
import sys
sys.path.append('/opt/airflow/dags/include')
from openweather_collector import get_and_process_weather_data

with DAG(
    dag_id='weather_data_pipeline',
    start_date=datetime(2025, 9, 30),
    schedule='0 */3 * * *',
    catchup=False,
    tags=['weather'],
) as dag:
    
    collect_weather_task = PythonOperator(
        task_id='get_and_process_weather_data',
        python_callable=get_and_process_weather_data # <-- 이 태스크가 실행할 파이썬 함수를 지정
    )