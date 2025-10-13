import requests
import psycopg2
import pandas as pd
from datetime import datetime, timezone, timedelta
import urllib3

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


def fetch_and_store_library_data():
    """
    동국대 도서관 좌석 현황 JSON을 가져와 PostgreSQL에 INSERT하는 함수.
    (매 실행 시 수집된 데이터가 누적 저장됨)
    """
    # --- 1. API 호출 ---
    url = "https://librsv.dongguk.edu/libraries/lib-status/-1"
    headers = {"User-Agent": "DGU_Lib_Airflow_Collector/1.0"}

    print("📡 도서관 데이터 수집 시작...")
    response = requests.get(url, headers=headers, timeout=10, verify=False)
    response.raise_for_status()
    data = response.json()
    rooms = data.get("data", [])
    print(f"✅ {len(rooms)}개 열람실 데이터 수집 완료")

    # --- 2. 현재 시각(한국 시간) 추가 ---
    now = datetime.now(timezone.utc) + timedelta(hours=9)  # Asia/Seoul 시간
    collected_at = now.strftime("%Y-%m-%d %H:%M:%S")

    # --- 3. pandas DataFrame으로 변환 ---
    df = pd.DataFrame(rooms)
    df["collected_at"] = collected_at  # 현재 수집시각 추가

    # --- 4. PostgreSQL 연결 ---
    db_host = "postgres"
    db_port = 5432
    db_name = "dgu_library"
    db_user = "airflow"
    db_password = "airflow"

    conn = None
    try:
        conn = psycopg2.connect(
            host=db_host,
            port=db_port,
            dbname=db_name,
            user=db_user,
            password=db_password
        )
        cur = conn.cursor()

        # --- 5. 테이블 생성 (없으면 자동 생성) ---
        create_table_sql = """
        CREATE TABLE IF NOT EXISTS library_status (
            id SERIAL PRIMARY KEY,
            code INT,
            group_code INT,
            name TEXT,
            sc_ck_mi TEXT,
            bg_img TEXT,
            note_book_yn TEXT,
            max_mi INT,
            max_renew_mi INT,
            start_tm TEXT,
            end_tm TEXT,
            wk_start_tm TEXT,
            wk_end_tm TEXT,
            wk_setting TEXT,
            wk_time_use_setting TEXT,
            wk_rsrv_use_yn TEXT,
            cnt INT,
            available INT,
            in_use INT,
            fix INT,
            disabled INT,
            fixed_seat INT,
            normal INT,
            unavailable INT,
            collected_at TIMESTAMP
        );
        """
        cur.execute(create_table_sql)
        conn.commit()

        # --- 6. INSERT 구문 ---
        insert_sql = """
        INSERT INTO library_status (
            code, group_code, name, sc_ck_mi, bg_img, note_book_yn,
            max_mi, max_renew_mi, start_tm, end_tm,
            wk_start_tm, wk_end_tm, wk_setting, wk_time_use_setting, wk_rsrv_use_yn,
            cnt, available, in_use, fix, disabled, fixed_seat, normal, unavailable,
            collected_at
        ) VALUES (
            %(code)s, %(groupCode)s, %(name)s, %(scCkMi)s, %(bgImg)s, %(noteBookYN)s,
            %(maxMi)s, %(maxRenewMi)s, %(startTm)s, %(endTm)s,
            %(wkStartTm)s, %(wkEndTm)s, %(wkSetting)s, %(wkTimeUseSetting)s, %(wkRsrvUseYn)s,
            %(cnt)s, %(available)s, %(inUse)s, %(fix)s, %(disabled)s, %(fixedSeat)s, %(normal)s, %(unavailable)s,
            %(collected_at)s
        );
        """

        # --- 7. 각 열람실 데이터 삽입 ---
        for room in rooms:
            room["collected_at"] = collected_at
            cur.execute(insert_sql, room)
            print(f"💾 INSERT 완료: {room['name']}")

        conn.commit()
        print(f"🎉 PostgreSQL 저장 완료 ({len(rooms)}행)")

    except Exception as e:
        print(f"❌ DB 저장 중 오류 발생: {e}")
        if conn:
            conn.rollback()
    finally:
        if conn:
            cur.close()
            conn.close()
