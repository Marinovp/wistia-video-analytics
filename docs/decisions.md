# Decision log

Each entry: what we decided, why, and what we gave up (the tradeoff).

## D1 - Glue for everything (Python Shell for ingestion, Spark for transforms)
- **Why:** one service to learn, schedule and monitor; Glue Workflows give a
  visible DAG; Python Shell costs 1/16 DPU so the API calls are cheap.
- **Tradeoff:** Lambda would start faster and is cheaper still, but would add
  a second orchestration mechanism.

## D2 - Medallion layers: raw (JSON) -> silver (Iceberg) -> gold (Iceberg)
- **Why:** raw is an untouched copy we can always replay; silver is clean and
  deduplicated; gold is shaped for business questions.
- **Tradeoff:** data is stored more than once (tiny cost at this volume).

## D3 - Apache Iceberg tables
- **Why:** `MERGE INTO` makes incremental loads idempotent (safe to re-run),
  plus ACID writes, schema evolution and time travel. Athena reads it natively.
- **Tradeoff:** more configuration than plain Parquet.

## D4 - Incremental strategy (FR7)
- Events: watermark = newest `received_at` seen; next run asks for
  `start_date = watermark - 1 day`. Overlap is deduplicated by `event_key`.
- Daily stats: last loaded date minus 3 days (recent days are still changing).
- Media metadata: re-landed only when `updated` changes.
- First run (no state) = full backfill.
- Spark job 1 re-reads the last 3 `ingest_date` raw partitions on every run, so a
  failed or skipped day is picked up automatically (MERGE keeps it idempotent).
  The very first run uses `--ingest_date ALL`.
- The state file is written **only after every media succeeded**, so a failed
  run is simply retried from the old watermark.

## D5 - Pagination (FR6)
- Wistia returns at most 100 items per page; we loop `page=1,2,...` until a
  page has fewer than 100 items. A safety cap stops runaway loops.
- New events arriving while we page can shift items, so the same event can
  appear twice in one run -> deduplicated in silver.

## D6 - Assumptions
- **Channel** (Facebook/YouTube) is not in the API. It is maintained in
  `config/media_channels.csv`. Mapping confirmed with: ____ (SME name).
- **play_count** in `fact_media_engagement` = number of viewing sessions
  (events) for that visitor/day.
- **play_rate** is only available per media (plays / loads), so the fact
  carries the media's play rate for that day.
- **total_watch_time_sec** = sum(percent_viewed x video duration).
- **watched_percent** = furthest point (max percent_viewed) that day.
- **visitor_id** = Wistia `visitor_key` (anonymous cookie id).

## D7 - Gold is rebuilt from silver on every run
- **Why:** simple and always consistent; the data is small (thousands of rows).
- **Tradeoff:** at millions of rows we would MERGE only the affected dates.

## D8 - Security
- Token in AWS Secrets Manager (cloud) and a git-ignored `.env` (laptop).
- GitHub deploys with OIDC: no long-lived AWS keys stored in GitHub.
- Least-privilege IAM: each role can only touch the S3 folders it needs.
- Visitor IPs are personal data: bucket is private, encrypted, not public.
