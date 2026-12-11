FROM apache/airflow:3.3.1

ARG AIRFLOW_VERSION=3.3.1
USER airflow

# Keep Airflow pinned while adding only the small packages used by the project.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" \
    "python-dotenv>=1.0,<2.0" \
    "psycopg[binary]>=3.2,<4.0"
