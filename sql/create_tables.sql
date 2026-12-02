-- Run ONCE in the Athena query editor, one statement at a time
-- (select a statement, then click Run).
-- The tables point at the Parquet folders transform.py rewrites every day,
-- so they always show the latest data. No reload needed.

CREATE DATABASE IF NOT EXISTS wistia;

CREATE EXTERNAL TABLE IF NOT EXISTS wistia.dim_media (
  media_id     STRING,
  title        STRING,
  url          STRING,
  created_at   TIMESTAMP,
  duration_sec DOUBLE,
  channel      STRING
)
STORED AS PARQUET
LOCATION 's3://mvsaquezdataengacademy/data_lake/inbound/wistia_api/processed/dim_media/';

CREATE EXTERNAL TABLE IF NOT EXISTS wistia.dim_visitor (
  visitor_id STRING,
  ip_address STRING,
  country    STRING
)
STORED AS PARQUET
LOCATION 's3://mvsaquezdataengacademy/data_lake/inbound/wistia_api/processed/dim_visitor/';

-- `date` needs backticks here because it is also a type name.
CREATE EXTERNAL TABLE IF NOT EXISTS wistia.fact_media_engagement (
  media_id             STRING,
  visitor_id           STRING,
  `date`               DATE,
  play_count           BIGINT,
  total_watch_time_sec DOUBLE,
  watched_percent      DOUBLE,
  play_rate            DOUBLE
)
STORED AS PARQUET
LOCATION 's3://mvsaquezdataengacademy/data_lake/inbound/wistia_api/processed/fact_media_engagement/';
