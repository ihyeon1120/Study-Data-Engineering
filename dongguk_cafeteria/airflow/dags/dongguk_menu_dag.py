from __future__ import annotations

import pendulum
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator


from include.crowler.get_cafeteria import run_crawling_for_all_cafeterias

with DAG(
    dag_id="dongguk_cafeteria_menu_v2",
    start_date=pendulum.datetime(2025, 9, 9, tz="Asia/Seoul"),
    schedule="0 8 * * *",
    catchup=False,
    tags=["crawling", "dongguk", "refactored"],
) as dag:
    
    crawl_all_menus = PythonOperator(
        task_id="crawl_all_cafeteria_menus",
        # 실행할 함수만 깔끔하게 지정
        python_callable=run_crawling_for_all_cafeterias,
    )