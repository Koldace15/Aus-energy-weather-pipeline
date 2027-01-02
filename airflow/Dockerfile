FROM apache/airflow:2.10.4
RUN pip install --no-cache-dir "apache-airflow==2.10.4" duckdb requests confluent-kafka "psycopg[binary]" python-dotenv
RUN python -m venv /opt/airflow/dbt_venv && PIP_USER=false /opt/airflow/dbt_venv/bin/pip install --no-cache-dir dbt-duckdb "duckdb==$(python -c 'import duckdb; print(duckdb.__version__)')"
ENV DBT_PROJECT_DIR=/opt/airflow/dbt
ENV DBT_PROFILES_DIR=/opt/airflow/dbt
ENV DBT_TARGET_PATH=/tmp/dbt_target
ENV DBT_LOG_PATH=/tmp/dbt_log