# Wistia Video Analytics

Pulls video engagement data from the Wistia Stats API into AWS, models it as a
star schema with PySpark, and makes it queryable in Athena.

## Architecture

```
Wistia API ──> ingest.py ──> S3 raw/ (JSON) ──> transform.py ──> S3 processed/ (Parquet) ──> Athena
              (Glue Python Shell)                 (Glue Spark)
                    ↕ state/watermarks.json
```

- **Ingestion** (`src/ingest.py`): incremental. A watermark per video stores the newest
  event seen; each run fetches only events from `watermark − 1 day`. Raw files are
  never overwritten. The watermark is saved only after every video succeeded.
- **Transform** (`src/transform.py`): reads all raw data, removes duplicate events
  (`event_key`), and rebuilds the three tables.
- **Orchestration:** a Glue Workflow runs ingest → transform once a day.
- **CI/CD:** GitHub Actions runs lint and tests on every pull request, and on merge
  to `main` uploads the scripts to S3 (AWS login via OIDC, no stored keys).

All AWS resources are in **us-west-1**, under
`s3://mvsaquezdataengacademy/data_lake/inbound/wistia_api/`.

## Data model

| Table | Grain | Columns |
|---|---|---|
| `dim_media` | one row per video | media_id, title, url, created_at, duration_sec, channel |
| `dim_visitor` | one row per visitor | visitor_id, ip_address, country |
| `fact_media_engagement` | video × visitor × day | play_count, total_watch_time_sec, watched_percent, play_rate |

`channel` is not in the API; it comes from `config/media_channels.csv`.

## Repo layout

```
src/ingest.py, src/transform.py   the two pipeline scripts
tests/                            unit tests (API and S3 are faked)
sql/                              Athena table definitions and data checks
infra/                            IAM policies and Glue job definitions
explore/                          API exploration scripts
docs/decisions.md                 decisions, assumptions and tradeoffs
```

## Run locally

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
pytest -v && ruff check src tests
python src/ingest.py --bucket mvsaquezdataengacademy   # needs AWS credentials
```

The Wistia API token is read from AWS Secrets Manager (`wistia/api_token`); it is
never stored in the code or the repo.
