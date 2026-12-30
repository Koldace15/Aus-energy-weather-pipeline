from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

"""
Run the producers on a schedule so new data keeps arriving in Kafka.
"""


SETTINGS = {
    "start_date": datetime(2026, 12, 1),
    "catchup": False,
    "max_active_runs": 1,
    "default_args": {"retries": 1, "retries_delay": timedelta(minutes=1)},
    "tags": ["energy"]
}

# Runs every 5 min: matches AEMO's 5-min file
with DAG("energy_producer", schedule="*/5 * * * *", **SETTINGS):
    BashOperator(
        task_id="send_energy_prices",
        bash_command=(
            "cd /opt/airflow && mkdir -p tmp/aemo "
            "&& python producers/energy_producer.py"
        ),
    )

# Runs at :50: before the :00 hourly copy job so weather data is ready in time
with DAG("weather_producer", schedule = "50 * * * *", **SETTINGS):
    BashOperator(
        task_id = "send_weather",
        bash_command = "cd /opt/airflow/ && python producers/weather_producer.py",
    )
