import duckdb

"""
Check the raw DuckDB tables for missing and empty values
"""

db = duckdb.connect("/opt/airflow/data/energy.duckdb", read_only=True)

CHECK_LIST = [
    ("raw_energy_prices", "settlement_date", 5, ["price", "demand"]),
    ("raw_weather", "weather_time", 60, ["temperature", "humidity", "wind_speed", "solar_radiation"]),
]

#For each checked table, report per-region row counts, missing time steps, first gap, and empty value rows.
for mesa, time_col, minutes, cols in CHECK_LIST:
    print(f"\n{mesa}")
    is_empty = " OR ".join(f"{col} IS NULL" for col in cols)
    rows = db.execute(
        f"""
        WITH times AS (
            SELECT
                region_id,
                {time_col} AS time,
                bool_or({is_empty}) AS has_empty
            FROM {mesa}
            GROUP BY 1, 2
        ),
        steps AS (
            SELECT
                *,
                lead(time) OVER (PARTITION BY region_id ORDER BY time) AS next_time
            FROM times
        )
        SELECT
            region_id,
            count(*),
            coalesce(sum(date_diff('minute', time, next_time) / {minutes} - 1), 0),
            min(time) FILTER (WHERE date_diff('minute', time, next_time) > {minutes}),
            count(*) FILTER (WHERE has_empty)
        FROM steps
        GROUP BY 1
        ORDER BY 1
        """
    ).fetchall()
    for region, found, missing, first_gap, empty in rows:
        print(f"{region}: {found} times, {int(missing)} missing, "
              f"first gap after {first_gap}, {empty} with empty values")