import os 
from datetime import datetime, timedelta

import duckdb
import psycopg2
from airflow.decorators import dag, task

DUCK_DB_PATH = "/opt/airflow/data/energy.duckdb"

TABLES = {
    "raw_energy_prices":{
        "columns":{
            "settlement_date": "TIMESTAMP",
            "region_id": "TEXT",
            "intervention": "INTEGER",
            "price": "DOUBLE",
            "demand": "DOUBLE",    
        },
        "key": "settlement_date, region_id, intervention"
    },
    "raw_weather":{
        "columns":{
            "weather_time": "TIMESTAMP",
            "region_id": "TEXT",
            "city": "TEXT",
            "temperature": "DOUBLE",
            "humidity": "DOUBLE",
            "wind_speed": "DOUBLE",
            "solar_radiation": "DOUBLE",    
        },
        "key": "weather_time, region_id",
    },
}

def copy_table(pg, duck, table, columns, key):
    """
    Copy rows that DuckDB doesn't have yet. Return how many.
    """
    columns_types = ", ".join(f"{name} {type_}" for name, type_ in columns.items())
    duck.execute(
        f"CREATE TABLE IF NOT EXISTS {table}"
        f"({columns_types}, loaded_at TIMESTAMP, PRIMARY KEY ({key}))"
    )
    
    newest = duck.execute(f"SELECT max(loaded_at) FROM {table}").fetchone()[0]
    newest = newest or datetime(2000, 1, 1)
    
    names = ", ".join(columns)
    with pg.cursor() as cur:
        cur.execute(
            f"SELECT {names}, loaded_at AT TIME ZONE 'UTC' FROM {table} "
            "WHERE loaded_at AT TIME ZONE 'UTC' > %s",
            (newest,),
        )
        rows = cur.fetchall()
    if rows:
        marks = ", ".join(["?"] * (len(columns) + 1))
        duck.execute("BEGIN")
        duck.executemany(
            f"INSERT OR REPLACE INTO {table} ({names}, loaded_at) VALUES ({marks})",
            rows,
        )
        duck.execute("COMMIT")
    return len(rows)

@dag(
    schedule = "@hourly",
    start_date = datetime(2026, 12, 1),
    catchup = False,
    max_active_runs = 1,
    default_args = {"retries": 3, "retry_delay": timedelta(minutes=5)},
    tags = ["energy"],
)

def postgres_to_duckdb():
    @task
    def copy_new_rows():
        pg = psycopg2.connect(
            host="postgres",
            dbname="energy",
            user=os.environ["POSTGRES_USER"],
            password=os.environ["POSTGRES_PASSWORD"],
        )
        duck = duckdb.connect(DUCK_DB_PATH)
        try:
            for mesa, info in TABLES.items():
                count = copy_table(pg, duck, mesa, info["columns"], info["key"])
                print(f"{mesa}: copied {count} rows")        
        finally:
            pg.close()
            duck.close()
    copy_new_rows()

postgres_to_duckdb()