# dags/include/openweather_collector.py

import requests
import pandas as pd
import psycopg2
from airflow.models import Variable

def get_and_process_weather_data():
    """
    OpenWeatherMap API를 호출하여 예보 데이터를 가져오고,
    가공하여 PostgreSQL DB에 UPSERT하는 함수.
    """
    
    # --- 1. API 요청 ---
    API_KEY = API_KEY = Variable.get("openweathermap_api_key")
    CITY_NAME = "Seoul"
    params = {'q': f'{CITY_NAME},KR', 'units': 'metric', 'lang': 'kr', 'appid': API_KEY, 'cnt': 8}
    base_url = "https://api.openweathermap.org/data/2.5/forecast"
    
    print("API 데이터 가져오기 시작...")
    response = requests.get(base_url, params=params)
    response.raise_for_status()
    data = response.json()
    print("API 데이터 가져오기 성공")

    # --- 2. 데이터 가공 ---
    city_info = data['city']
    forecast_list = data['list']
    processed_data = []

    for item in forecast_list:
        row = {
            'forecast_time': pd.to_datetime(item['dt'], unit='s').tz_localize('UTC').tz_convert('Asia/Seoul'),
            'city_id': city_info['id'], 'city_name': city_info['name'], 'country': city_info['country'],
            'temp': item['main']['temp'], 'feels_like': item['main']['feels_like'], 'temp_min': item['main']['temp_min'],
            'temp_max': item['main']['temp_max'], 'pressure': item['main']['pressure'], 'humidity': item['main']['humidity'],
            'weather_main': item['weather'][0]['main'], 'weather_description': item['weather'][0]['description'],
            'wind_speed': item['wind']['speed'], 'wind_deg': item['wind']['deg'], 'wind_gust': item['wind'].get('gust', 0.0),
            'clouds_all': item['clouds']['all'], 'visibility': item['visibility'], 'pop': item['pop'],
            'rain_3h': item.get('rain', {}).get('3h', 0.0), 'snow_3h': item.get('snow', {}).get('3h', 0.0)
        }
        processed_data.append(row)
        
    df = pd.DataFrame(processed_data)
    print("DataFrame 생성 성공")

    # --- 3. DB에 저장 (UPSERT) ---
    db_host = "postgres"
    db_port = 5432; db_name = "airflow"; db_user = "airflow"; db_password = "airflow"

    upsert_sql = """
        INSERT INTO openweather_forecast (
            forecast_time, city_id, city_name, country, temp, feels_like, 
            temp_min, temp_max, pressure, humidity, weather_main, 
            weather_description, wind_speed, wind_deg, wind_gust, clouds_all, 
            visibility, pop, rain_3h, snow_3h
        ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        ON CONFLICT (city_id, forecast_time) DO UPDATE SET
            city_name = EXCLUDED.city_name, country = EXCLUDED.country,
            temp = EXCLUDED.temp, feels_like = EXCLUDED.feels_like,
            temp_min = EXCLUDED.temp_min, temp_max = EXCLUDED.temp_max,
            pressure = EXCLUDED.pressure, humidity = EXCLUDED.humidity,
            weather_main = EXCLUDED.weather_main, weather_description = EXCLUDED.weather_description,
            wind_speed = EXCLUDED.wind_speed, wind_deg = EXCLUDED.wind_deg,
            wind_gust = EXCLUDED.wind_gust, clouds_all = EXCLUDED.clouds_all,
            visibility = EXCLUDED.visibility, pop = EXCLUDED.pop,
            rain_3h = EXCLUDED.rain_3h, snow_3h = EXCLUDED.snow_3h;
    """

    ordered_columns = [
        'forecast_time', 'city_id', 'city_name', 'country', 'temp', 'feels_like',
        'temp_min', 'temp_max', 'pressure', 'humidity', 'weather_main', 
        'weather_description', 'wind_speed', 'wind_deg', 'wind_gust', 'clouds_all', 
        'visibility', 'pop', 'rain_3h', 'snow_3h'
    ]
    records_to_insert = [tuple(x) for x in df[ordered_columns].to_numpy()]

    conn = None
    try:
        conn = psycopg2.connect(host=db_host, port=db_port, dbname=db_name, user=db_user, password=db_password)
        cursor = conn.cursor()
        
        # for 반복문으로 한 줄씩 UPSERT 실행
        for record in records_to_insert:
            cursor.execute(upsert_sql, record)
            
        conn.commit()
        print(f"{len(records_to_insert)}개 데이터의 UPSERT 성공!")

    except Exception as e:
        print(f"DB 저장 중 오류 발생: {e}")
        if conn: conn.rollback()
    finally:
        if conn:
            cursor.close()
            conn.close()