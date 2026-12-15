# Spotify Listening History Data Pipeline

A learning and portfolio project for collecting Spotify listening events, preserving raw API responses, validating event-level records, loading PostgreSQL Silver tables, and building analytical Gold models with dbt.

> **Execution status:** the unit suite and offline dbt SQL checks have run locally. A real Spotify, S3, PostgreSQL, or Docker end-to-end run has not been completed. This Windows environment has no Docker or WSL, no Spotify credentials, and no configured AWS account or bucket. Do not present the pipeline as production-deployed until those integrations have been run successfully.

## Architecture

```mermaid
flowchart LR
    Spotify[Spotify Web API] --> Auth[OAuth PKCE and refresh]
    Auth --> Extract[Hourly extraction with overlap watermark]
    Extract --> Bronze[S3 Bronze: immutable JSON pages and manifests]
    Bronze --> Transform[Pandas validation and flattening]
    Transform --> Valid[Valid event records]
    Transform --> Rejects[S3 rejects with reason codes]
    Valid --> Silver[PostgreSQL silver.plays]
    Silver --> Dbt[dbt staging, dimensions, facts, and marts]
    Dbt --> Gold[PostgreSQL gold models]
    Gold --> PowerBI[Power BI Desktop report]
    Airflow[Apache Airflow DAG] -. orchestrates .-> Extract
    Airflow -. orchestrates .-> Transform
    Airflow -. orchestrates .-> Silver
    Airflow -. orchestrates .-> Dbt
```

Airflow metadata and pipeline warehouse data use separate PostgreSQL services. XCom carries S3 manifest keys and count metadata; it does not carry DataFrames or tokens.

## Repository layout

```text
src/spotify_pipeline/     OAuth, extraction, Bronze, transforms, warehouse, orchestration
dags/                     Active Airflow 3 DAG
sql/                      PostgreSQL Silver schema
dbt/                      Gold models, tests, and environment-based profile
tests/                    Synthetic unit and configuration tests
powerbi/                  Dashboard guide and DAX measures
legacy_dags/              Original tutorial DAGs, preserved but not loaded by Compose
legacy/                   Original tutorial README, preserved for reference
Extract.py, Transform.py,
Load.py, Delete_tables.py  Original SQLite tutorial implementation, preserved
```

The local `my_played_tracks.sqlite` file was empty and was removed from Git earlier; `Load.py` remains unchanged as the tutorial implementation. New local SQLite files, credentials, and listening data are ignored by Git.

## Data grain and limits

- Silver stores one row per listening event. The initial primary key is `(played_at, track_id)`.
- Repeated plays of the same track at different timestamps remain distinct.
- If two events share the same timestamp and track ID, both are rejected with `candidate_key_collision`. The source endpoint does not provide a stronger event ID, so this key assumption remains a known limitation.
- Spotify’s [recently played endpoint](https://developer.spotify.com/documentation/web-api/reference/get-recently-played) returns at most 50 items (default 20), supports `after` or `before` but not both, and does not support podcast episodes. The pipeline follows returned pages and only requests forward from a watermark; it is not an unlimited historical backfill.
- Extraction starts 24 hours back when Silver is empty. Later runs use `MAX(played_at)` from Silver minus a configurable overlap. A failed fetch, transform, or database transaction does not move that database watermark.
- If the computer or container is offline, listening events can be missed. The endpoint is not a complete listening-history export.
- The Personal Spotify API tier currently requires Premium for the app owner and allows the owner plus up to five allowlisted users. See [Spotify access tiers](https://developer.spotify.com/documentation/web-api/concepts/access-tiers) and [user management](https://developer.spotify.com/documentation/web-api/concepts/user-management). Recheck Spotify’s developer terms before sharing or expanding use.

## Local setup

### 1. Install Python dependencies

Python 3.11 or newer is required. A virtual environment is recommended:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -e ".[test,dbt]"
```

On Linux or macOS, activate `.venv` and use `python -m pip` instead. Docker runs Airflow in its supported Linux container; Airflow itself is not supported natively on Windows.

### 2. Configure local settings

Copy `.env.example` to `.env` and edit it locally. Never paste Spotify or AWS credentials into chat or commit `.env`.

Generate independent database passwords from hex characters so they are safe in the PostgreSQL URL, for example:

```powershell
python -c "import secrets; print(secrets.token_hex(32))"
```

Generate the Airflow Fernet key:

```powershell
python -c "import base64,secrets; print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())"
```

Use those values in `.env`. Create a Spotify app in the [Developer Dashboard](https://developer.spotify.com/dashboard), register exactly `http://127.0.0.1:8888/callback`, and put its Client ID in `.env`. The flow uses Authorization Code with PKCE and the `user-read-recently-played` scope; it does not need a Client Secret. Spotify requires loopback IP syntax rather than `localhost` for local redirect URIs. See [PKCE](https://developer.spotify.com/documentation/web-api/concepts/authorization-code-pkce-flow) and [redirect URI rules](https://developer.spotify.com/documentation/web-api/concepts/redirect-uri).

### 3. Authorize Spotify locally

```powershell
.\.venv\Scripts\spotify-pipeline.exe auth
```

The command opens your browser. Spotify returns to the local loopback callback, then the tool writes access and refresh tokens to `.secrets/spotify_tokens.json`. The file is ignored by Git. If the refresh token expires or is revoked, run the command again.

### 4. Prepare AWS without creating resources from this project

Create or select a **private S3 bucket yourself** and set `S3_BUCKET`, `AWS_REGION`, `AWS_PROFILE`, and `AWS_CONFIG_DIR` in `.env`. The application does not create buckets, IAM users, or other AWS resources.

Use a least-privilege IAM policy limited to this bucket and the `bronze/*`, `silver-stage/*`, and `rejects/*` prefixes. The runtime needs `s3:GetObject` and `s3:PutObject`; Silver rebuild additionally needs `s3:ListBucket` restricted to `bronze/*`. It does not need `s3:DeleteObject`. Raw object keys are unique and writes use S3 conditional create requests. Set an AWS Budget alert before the first run; even low-volume S3 and API usage can incur charges.

The Compose file mounts the AWS shared configuration directory read-only. On Windows, use a forward-slash absolute path such as `C:/Users/your-name/.aws` in `.env`.

### 5. Check configuration and start local services

After filling every required `.env` value:

```powershell
docker compose config
docker compose up --build
```

The Compose setup creates two local PostgreSQL services: Airflow metadata and the `spotify_warehouse` data warehouse. It does not create AWS resources. The Airflow API is bound to `127.0.0.1:8080`; its first-run password is generated and persisted in the `airflow-home` volume. Read it locally with:

```powershell
docker compose exec airflow-api-server cat /opt/airflow/airflow-home/simple_auth_manager_passwords.json.generated
```

Log in as the `AIRFLOW_ADMIN_USERNAME` from `.env`, unpause `spotify_listening_pipeline`, and trigger it. The DAG is scheduled hourly with `catchup=False`, three retries with exponential backoff, timeouts, and one active run at a time.

The warehouse is exposed on host port `5433`. The API appends validated data into `silver.plays`; dbt creates Gold models in the `gold` schema.

## Pipeline stages

1. **Refresh auth:** load the local token and refresh it before expiry without logging the token.
2. **Extract to Bronze:** read the Silver watermark, subtract overlap, fetch paginated responses, and write original response bodies plus a manifest to S3.
3. **Validate and transform:** flatten track, album, artist, context, and timestamp fields. Invalid records and collision rows are stored under the `rejects/` prefix with reason codes.
4. **Load Silver:** insert valid events and audit counts in one PostgreSQL transaction with `ON CONFLICT (played_at, track_id) DO NOTHING`.
5. **Build Gold:** dbt creates `dim_track`, `dim_artist`, `dim_date`, `bridge_track_artist`, `fact_plays`, and artist, track, and daily marts.
6. **Reconcile:** verify source/valid/rejected/inserted counts and mark the ingestion audit row successful.

`track_duration_ms` is Spotify track metadata, not actual time listened. The Gold models avoid follower counts, track popularity, and other unavailable metrics.

## Tests and checks

Run the local unit suite:

```powershell
.\.venv\Scripts\python.exe -m pytest -q
```

Run the offline dbt checks:

```powershell
$env:DBT_WAREHOUSE_HOST = "127.0.0.1"
$env:DBT_WAREHOUSE_PORT = "5433"
$env:DBT_WAREHOUSE_USER = "synthetic"
$env:DBT_WAREHOUSE_PASSWORD = "synthetic"
$env:DBT_WAREHOUSE_DATABASE = "spotify_warehouse"
$env:DBT_WAREHOUSE_SCHEMA = "gold"
.\.venv\Scripts\dbt.exe parse --no-partial-parse --project-dir dbt --profiles-dir dbt/profiles
.\.venv\Scripts\dbt.exe compile --no-populate-cache --no-introspect --project-dir dbt --profiles-dir dbt/profiles
.\.venv\Scripts\python.exe scripts/validate_dbt_sql.py
```

These checks do not connect to Spotify, AWS, or PostgreSQL. The GitHub Actions workflow runs unit tests, dbt parse/compile plus SQL parsing, and an Airflow DAG parse on Linux. A live run is still needed to verify service startup, API permissions, S3 policy, PostgreSQL transactions, dbt model execution, and the Airflow UI.

## Recovery and rebuild

- **401 / expired access token:** the refresh task refreshes it. If Spotify returns `invalid_grant`, reauthorize locally using the command above.
- **429 or transient API failures:** GET requests retry 429 and transient 5xx responses, honoring `Retry-After`. Spotify quota and rate limits still apply.
- **Empty response:** the raw empty response is preserved, transformation emits zero valid and rejected records, and the run can reconcile with zero rows.
- **Rejected records:** inspect the private S3 `rejects/` object for reason codes and source items. Never copy personal records into public examples.
- **S3 or PostgreSQL unavailable:** Airflow retries the task. A PostgreSQL transaction rolls back the event inserts and audit row together.
- **Rebuild Silver from Bronze:** back up Silver first, then run `spotify-pipeline rebuild-silver --confirm-truncate` in a configured environment. This explicitly truncates `silver.plays` and `silver.ingestion_audit` before replaying committed Bronze manifests. It does not delete or rewrite Bronze. Afterward, run `dbt build` to refresh Gold. Do not run this command against a database whose current Silver data you need to retain.
- **Stop local containers:** `docker compose down` stops services and keeps named database volumes. Avoid `docker compose down --volumes` unless you intend to erase local Airflow and warehouse databases.

## Power BI

Power BI Desktop is not installed in this environment, so there is no `.pbix` artifact and no report execution is claimed. The report layout, model connection steps, and DAX measures are in [`powerbi/dashboard_guide.md`](powerbi/dashboard_guide.md) and [`powerbi/measures.dax`](powerbi/measures.dax). The guide uses only collected event counts and labels UTC hour metrics accordingly.

## Legacy tutorial code

The original root-level SQLite scripts, original README, and old Airflow DAGs are preserved for comparison. The active Compose setup only mounts `dags/`, so it does not load `legacy_dags/`. Do not run `Delete_tables.py` unless you deliberately want to drop the legacy SQLite tables.

## License

MIT. See [LICENSE](LICENSE).
