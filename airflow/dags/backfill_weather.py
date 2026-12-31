import csv
from datetime import date, datetime, timedelta
from pathlib import Path

import duckdb
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

"""
Download yearly Open-meteo weather history CSVs.
"""


DUCK_DB_PATH = "/opt/airflow/data/energy.duckdb"
HISTORY_DIR = Path("/opt/airflow/data/history/weather")
URL = "https://archive-api.open-meteo.com/v1/archive"
FIRST_YEAR = 2024

#Regions: city, lat, lon
CITIES = {
    "NSW1": ("SYDNEY", -33.87, 151.21),
    "QLD1": ("BRISBANE", -27.47, 153.03),
    "SA1": ("ADELAIDE", -34.93, 138.60),
    "TAS1": ("HOBART", -42.88, 147.33),
    "VIC1": ("MELBOURNE", -37.81, 144.96),
}
FIELDS = [
    "temperature_2m",
    "relative_humidity_2m",
    "wind_speed_10m",
    "shortwave_radiation",
]

def download_files():
    """
    Download yearly Open-meteo weather history CSVs.
    """
    
    HISTORY_DIR.mkdir(parents=True, exist_ok=True)
    session = requests.Session()
    retries = Retry(total=4, backoff_factor=5, status_forcelist=[429,500,502,503,504])
    session.mount("https://", HTTPAdapter(max_retries=retries))
    
    yesterday = date.today()-timedelta(days=1)
    for region, (city, latitude, longitude) in CITIES.items():
        for anos in range(FIRST_YEAR, yesterday.year + 1):
            response = session.get(
                URL,
                params = {
                    "latitude": latitude,
                    "longitude": longitude,
                    "start_date": f"{anos}-01-01",
                    "end_date": min(date(anos, 12, 31),yesterday).isoformat(),
                    "hourly": ",".join(FIELDS),
                    "timezone": "Australia/Brisbane",
                },
                timeout=60,
            )
            response.raise_for_status()
            hourly = response.json()["hourly"]
            
            with open(HISTORY_DIR / f"{region}_{anos}.csv", "w", newline="") as file:
                writer = csv.writer(file)
                writer.writerow(["weather_time", "region_id", "city", *FIELDS])
                columns = [hourly["time"]] + [hourly[field] for field in FIELDS]
                for time_, *values in zip(*columns):
                    if values[0] is not None:
                        writer.writerow([time_, region, city, *values])
            print(f"Downloaded {city} {anos}") 
def load_files():
    """
    Backfill raw weather data from the downloaded CSVs into DuckDB
    """
    
    duck = duckdb.connect(DUCK_DB_PATH)
    try:
        duck.execute(
            f"""
            INSERT OR IGNORE INTO raw_weather
                (weather_time, region_id, city, temperature, humidity,
                 wind_speed, solar_radiation)
            SELECT
                strptime(weather_time, '%Y-%m-%dT%H:%M'),
                region_id,
                city,
                CAST(temperature_2m AS DOUBLE),
                CAST(relative_humidity_2m AS DOUBLE),
                CAST(wind_speed_10m AS DOUBLE),
                CAST(shortwave_radiation AS DOUBLE)
            FROM read_csv('{HISTORY_DIR}/*.csv', header=true, all_varchar=true)
            """
        )
        total = duck.execute("SELECT count(*) FROM raw_weather").fetchone()[0]
        print(f"raw_weather now has {total} rows")
    finally:
        duck.close()

with DAG(
    "backfill_weather",
    schedule = None,
    start_date = datetime(2026, 12, 1),
    catchup = False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=2)},
    tags=["energy", "backfill"],
):
    download = PythonOperator(task_id="download_files", python_callable=download_files)
    load = PythonOperator(task_id="load_files", python_callable=load_files)
    download >> load