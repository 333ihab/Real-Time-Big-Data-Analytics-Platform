# Airflow image for the CSC5355 data platform.
# Build context: the repository root (see compose.airflow.yaml), filtered by
# Dockerfile.dockerignore so that only the files below are sent to Docker.
ARG AIRFLOW_VERSION=3.3.2
ARG PYTHON_VERSION=3.12
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}
ARG AIRFLOW_VERSION=3.3.2
ARG PYTHON_VERSION=3.12

# Trino provider, pinned by Airflow's official constraints for this release.
RUN pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" \
      "apache-airflow-providers-trino" \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

# dbt in its own virtual environment (kept separate from Airflow's packages),
# installed from the same pinned file as dbt_project/.venv on the host.
USER root
RUN mkdir -p /opt/dbt-venv && chown airflow:0 /opt/dbt-venv
USER airflow
COPY --chown=airflow:0 dbt_project/requirements.txt /tmp/dbt-requirements.txt
RUN python -m venv /opt/dbt-venv \
 && /opt/dbt-venv/bin/pip install --no-cache-dir -r /tmp/dbt-requirements.txt \
 && /opt/dbt-venv/bin/dbt --version
