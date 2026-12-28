FROM apache/airflow:3.4.1-python3.14

WORKDIR /opt/airflow

COPY --chown=airflow:0 pyproject.toml uv.lock README.md ./
COPY --chown=airflow:0 src/ ./src/

RUN --mount=type=cache,target=/home/airflow/.cache/pip,uid=50000,gid=0 \
  pip install "apache-airflow==3.4.1" .

COPY --chown=airflow:0 ingestion/ ./ingestion/
COPY --chown=airflow:0 dbt/ ./dbt/
COPY --chown=airflow:0 airflow/dags/ ./airflow/dags/

ENV PYTHONPATH=/opt/airflow
ENV AIRFLOW__CORE__DAGS_FOLDER=/opt/airflow/airflow/dags