from pathlib import Path

import pytest


def test_airflow_dag_parses_and_has_expected_dependencies(monkeypatch, tmp_path):
    try:
        import airflow  # noqa: F401
        from airflow.models import DagBag
    except ModuleNotFoundError as exc:
        if exc.name in {"airflow", "fcntl"}:
            pytest.skip(f"Airflow parsing is unavailable on this platform: {exc.name}")
        raise

    monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path / "airflow-home"))
    monkeypatch.setenv("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
    root = Path(__file__).resolve().parents[1]
    bag = DagBag(dag_folder=str(root / "dags"), safe_mode=False)
    assert bag.import_errors == {}
    dag = bag.dags["spotify_listening_pipeline"]

    expected = [
        "refresh_auth_task",
        "extract_to_bronze_task",
        "validate_transform_task",
        "load_silver_task",
        "dbt_build_task",
        "reconcile_and_log_task",
    ]
    assert [task.task_id for task in dag.tasks] == expected
    assert dag.get_task("extract_to_bronze_task").upstream_task_ids == {"refresh_auth_task"}
    assert dag.get_task("validate_transform_task").upstream_task_ids == {"extract_to_bronze_task"}
    assert dag.get_task("load_silver_task").upstream_task_ids == {"validate_transform_task"}
    assert dag.get_task("dbt_build_task").upstream_task_ids == {"load_silver_task"}
    assert dag.get_task("reconcile_and_log_task").upstream_task_ids == {
        "validate_transform_task", "dbt_build_task"
    }
    assert dag.schedule == "0 * * * *"
    assert dag.catchup is False
    assert dag.max_active_runs == 1
