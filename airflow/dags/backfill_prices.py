"""Load AEMO price and demand history into DuckDB. Start it by hand."""
import time
from datetime import datetime, timedelta
from pathlib import Path

import duckdb
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator

DUCK_DB_PATH = "/opt/airflow/data/energy.duckdb"
HISTORY_DIR = Path("/opt/airflow/data/history/prices")
BASE_URL = "https://aemo.com.au/aemo/data/nem/priceanddemand"
REGIONS = ["NSW1", "QLD1", "SA1", "TAS1", "VIC1"]
FIRST_YEAR = 2024


def list_months():
    """Return every month from January 2024 to now, like '202401'."""
    now = datetime.now()
    return [
        f"{year}{month:02d}"
        for year in range(FIRST_YEAR, now.year + 1)
        for month in range(1, 13)
        if (year, month) <= (now.year, now.month)
    ]


def download_files():
    """
    Download monthly AEMO price-and-demand CSVs into HISTORY_DIR
    """
    HISTORY_DIR.mkdir(parents=True, exist_ok=True)
    months = list_months()
    for month in months:
        is_current = month == months[-2:]
        for region in REGIONS:
            name = f"PRICE_AND_DEMAND_{month}_{region}.csv"
            path = HISTORY_DIR / name
            if path.exists() and not is_current:
                continue

            response = requests.get(
                f"{BASE_URL}/{name}",
                headers={"User-Agent": "Mozilla/5.0"},
                timeout=60,
            )
            if response.status_code == 404 and is_current:
                print(f"{name}: not published yet")
                continue
            response.raise_for_status()
            if "SETTLEMENTDATE" not in response.text[:200]:
                raise ValueError(f"{name} is not a price file")

            path.write_text(response.text)
            print(f"Downloaded {name}")
            time.sleep(0.5)


def load_files():
    """
    Backfill raw energy prices from downloaded history CSV.
    """
    
    duck = duckdb.connect(DUCK_DB_PATH)
    try:
        for month in list_months():
            pattern = f"PRICE_AND_DEMAND_{month}_*.csv"
            if not list(HISTORY_DIR.glob(pattern)):
                continue
            duck.execute(
                f"""
                INSERT OR IGNORE INTO raw_energy_prices
                    (settlement_date, region_id, intervention, price, demand)
                SELECT
                    strptime(SETTLEMENTDATE, '%Y/%m/%d %H:%M:%S'),
                    REGION,
                    0,
                    CAST(RRP AS DOUBLE),
                    CAST(TOTALDEMAND AS DOUBLE)
                FROM read_csv('{HISTORY_DIR}/{pattern}', header=true, all_varchar=true)
                """
            )
            print(f"Loaded {month}")
        total = duck.execute("SELECT count(*) FROM raw_energy_prices").fetchone()[0]
        print(f"raw_energy_prices now has {total} rows")
    finally:
        duck.close()


with DAG(
    "backfill_prices",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=2)},
    tags=["energy", "backfill"],
):
    download = PythonOperator(task_id="download_files", python_callable=download_files)
    load = PythonOperator(task_id="load_files", python_callable=load_files)
    download >> load