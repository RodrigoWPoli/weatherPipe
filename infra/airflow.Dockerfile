FROM apache/airflow:3.0.0-python3.11

# Pin apache-airflow in the same install so pip cannot upgrade or downgrade
# Airflow's own dependencies while resolving the extra packages.
RUN pip install --no-cache-dir \
    "apache-airflow==${AIRFLOW_VERSION}" \
    "polars>=1.39.3" \
    "deltalake>=1.5.0" \
    "httpx>=0.28.1" \
    "pendulum>=3.2.0" \
    "psycopg2-binary>=2.9"
