ARG AIRFLOW_VERSION=3.4.1
FROM apache/airflow:${AIRFLOW_VERSION}-python3.12

ARG AIRFLOW_VERSION
USER airflow
WORKDIR /opt/airflow/project

COPY --chown=airflow:root pyproject.toml README.md ./
COPY --chown=airflow:root src ./src
COPY --chown=airflow:root sql ./sql

# Keep the installed Airflow version aligned with the base image and use its
# published constraints to prevent dependency resolution from upgrading Airflow.
RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.12.txt" \
    "apache-airflow==${AIRFLOW_VERSION}" .

# dbt has a separate dependency set from Airflow. Isolate it so its packages
# cannot replace or conflict with Airflow's constraint-pinned runtime.
USER root
RUN python -m venv /opt/dbt-venv \
    && chown -R airflow:root /opt/dbt-venv
USER airflow
RUN /opt/dbt-venv/bin/pip install --no-cache-dir \
    "dbt-core>=1.11,<1.12" "dbt-postgres>=1.11,<1.12"

ENV PYTHONPATH="/opt/airflow/project/src"
ENV DBT_EXECUTABLE="/opt/dbt-venv/bin/dbt"
WORKDIR /opt/airflow
