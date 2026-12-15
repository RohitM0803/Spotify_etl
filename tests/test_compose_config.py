from pathlib import Path

import yaml


ROOT = Path(__file__).resolve().parents[1]


def test_airflow_metadata_and_warehouse_are_separate_compose_services():
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    assert compose["services"]["airflow-db"]["environment"]["POSTGRES_DB"] == "airflow"
    assert compose["services"]["warehouse-db"]["environment"]["POSTGRES_DB"] == "spotify_warehouse"
    assert compose["services"]["airflow-api-server"]["depends_on"]["airflow-init"]["condition"] == (
        "service_completed_successfully"
    )


def test_dag_and_bronze_mounts_use_existing_lowercase_folder():
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    volumes = compose["x-airflow-common"]["volumes"]
    assert "./dags:/opt/airflow/dags:ro" in volumes
    assert (ROOT / "dags" / "spotify_pipeline_dag.py").is_file()


def test_local_secrets_and_database_files_are_ignored():
    ignore = (ROOT / ".gitignore").read_text(encoding="utf-8")
    assert ".env" in ignore
    assert ".secrets/" in ignore
    assert "*.sqlite" in ignore


def test_spotify_and_aws_settings_are_only_available_to_scheduler():
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    services = compose["services"]
    scheduler = services["airflow-scheduler"]
    api_server = services["airflow-api-server"]
    assert "SPOTIFY_CLIENT_ID" in scheduler["environment"]
    assert "S3_BUCKET" in scheduler["environment"]
    assert "SPOTIFY_CLIENT_ID" not in api_server["environment"]
    assert "S3_BUCKET" not in api_server["environment"]
    assert any(".secrets:/opt/airflow/secrets" in volume for volume in scheduler["volumes"])
    assert not any(".secrets:/opt/airflow/secrets" in volume for volume in api_server["volumes"])
