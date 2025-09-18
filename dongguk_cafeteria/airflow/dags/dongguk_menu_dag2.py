from __future__ import annotations

import pendulum
import requests
from bs4 import BeautifulSoup

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator

# -------------------------------------------------------------------
# ## 1. 비즈니스 로직 (크롤링 함수)
# -------------------------------------------------------------------

def get_today_timestamp_kst() -> int:
    """KST 기준 오늘 0시 0분 0초 유닉스 타임스탬프를 반환합니다."""
    kst = pendulum.timezone("Asia/Seoul")
    today_kst = pendulum.now(kst).start_of('day')
    return int(today_kst.timestamp())

def crawl_and_print_menu(code: int, name: str, execution_date_ts: int):
    """지정된 식당 코드로 메뉴를 크롤링하고 결과를 print 합니다."""
    url = f"https://dgucoop.dongguk.edu/mobile/menu.html?code={code}&sday={execution_date_ts}"
    
    print(f"--- 🏫 {name} 메뉴 크롤링 시작 (URL: {url}) ---")
    
    try:
        response = requests.get(url)
        response.raise_for_status()
        response.encoding = 'utf-8'
        soup = BeautifulSoup(response.text, 'html.parser')
        menu_table = soup.find('table')

        if not menu_table:
            print("해당 날짜의 메뉴 정보를 찾을 수 없습니다.\n")
            return

        menu_rows = menu_table.find_all('tr')[1:]
        
        for row in menu_rows:
            cols = row.find_all('td')
            if len(cols) < 3:
                continue
            
            corner = cols[0].text.strip().replace('\n', ' ')
            
            for br in cols[1].find_all("br"): br.replace_with("\n")
            lunch = cols[1].text.strip() or '정보 없음'
            
            for br in cols[2].find_all("br"): br.replace_with("\n")
            dinner = cols[2].text.strip() or '정보 없음'
            
            print(f"[{corner}] (중식): {lunch} / (석식): {dinner}")

        print("-" * 30 + "\n")

    except requests.exceptions.RequestException as e:
        print(f"오류 발생: {e}\n")

def run_crawling_for_all_cafeterias():
    """모든 식당의 메뉴를 크롤링하는 메인 함수"""
    today_ts = get_today_timestamp_kst()
    cafeterias = {
        5: "상록원 3층",
        1: "상록원 2층",
        7: "상록원 1층"
    }
    for code, name in cafeterias.items():
        crawl_and_print_menu(code, name, today_ts)


# -------------------------------------------------------------------
# ## 2. Airflow DAG 정의
# -------------------------------------------------------------------

with DAG(
    dag_id="dongguk_menu_combined",  # 이전 DAG와 겹치지 않게 새 이름 사용
    start_date=pendulum.datetime(2025, 9, 9, tz="Asia/Seoul"),
    schedule="0 8 * * *",
    catchup=False,
    tags=["crawling", "dongguk", "combined"],
) as dag:
    
    crawl_all_menus = PythonOperator(
        task_id="crawl_all_cafeteria_menus",
        # 같은 파일 안에 있는 함수를 직접 지정
        python_callable=run_crawling_for_all_cafeterias,
    )