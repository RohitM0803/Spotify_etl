"""Hourly Spotify pipeline DAG; XCom values contain keys/counts, never DataFrames."""

from __future__ import annotations

import logging
from datetime import timedelta

import pendulum
from airflow.sdk import dag, get_current_context, task

from spotify_pipeline.config import Settings
from spotify_pipeline.pipeline import (
    airflow_run_uuid,
    build_gold,
    extract_to_bronze,
    load_silver_stage,
    reconcile_pipeline_run,
    record_pipeline_failure,
    refresh_auth,
    transform_bronze,
)

LOGGER = logging.getLogger(__name__)
TASK_TIMEOUT = timedelta(minutes=20)


def _failure_callback(context) -> None:
    """Record only the exception type; exception text can contain sensitive data."""
    airflow_context = context.get("dag_run")
    if airflow_context is None:
        return
    ti = context.get("ti")
    try:
        extraction = ti.xcom_pull(task_ids="extract_to_bronze_task") if ti else None
    except Exception as exc:
        LOGGER.warning("Failure callback could not read extraction metadata (%s)", type(exc).__name__)
        extraction = None
    run_id = (
        extraction["run_id"]
        if isinstance(extraction, dict) and extraction.get("run_id")
        else airflow_run_uuid(
            airflow_context.dag_id,
            airflow_context.run_id,
            getattr(ti, "try_number", 1),
        )
    )
    exception = context.get("exception")
    failure_type = type(exception).__name__ if exception is not None else "TaskFailure"
    record_pipeline_failure(
        settings=Settings.from_env(), run_id=run_id, failure_type=failure_type
    )


@dag(
    dag_id="spotify_listening_pipeline",
    description="Extract Spotify listening events to S3, validate, load Silver, build Gold, reconcile",
    schedule="0 * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-engineering",
        "retries": 3,
        "retry_delay": timedelta(minutes=1),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=15),
        "execution_timeout": TASK_TIMEOUT,
        "on_failure_callback": _failure_callback,
    },
    tags=["spotify", "portfolio", "hourly"],
)
def spotify_listening_pipeline():
    """Refresh auth -> extract -> validate -> load -> dbt -> reconcile."""

    @task(execution_timeout=timedelta(minutes=2))
    def refresh_auth_task() -> bool:
        refresh_auth(Settings.from_env())
        return True

    @task
    def extract_to_bronze_task(_auth_ready: bool) -> dict:
        context = get_current_context()
        run_uuid = airflow_run_uuid(
            context["dag"].dag_id, context["run_id"], context["ti"].try_number
        )
        return extract_to_bronze(settings=Settings.from_env(), run_id=run_uuid)

    @task
    def validate_transform_task(extraction: dict) -> dict:
        return transform_bronze(settings=Settings.from_env(), extraction=extraction)

    @task
    def load_silver_task(transformed: dict) -> dict:
        return load_silver_stage(settings=Settings.from_env(), transformed=transformed)

    @task(execution_timeout=timedelta(minutes=16))
    def dbt_build_task(_load_summary: dict) -> bool:
        build_gold(settings=Settings.from_env())
        return True

    @task
    def reconcile_and_log_task(transformed: dict, _dbt_succeeded: bool) -> dict:
        return reconcile_pipeline_run(
            settings=Settings.from_env(), run_id=transformed["run_id"]
        )

    auth_ready = refresh_auth_task()
    extraction = extract_to_bronze_task(auth_ready)
    transformed = validate_transform_task(extraction)
    loaded = load_silver_task(transformed)
    gold_built = dbt_build_task(loaded)
    reconcile_and_log_task(transformed, gold_built)


spotify_listening_pipeline()
