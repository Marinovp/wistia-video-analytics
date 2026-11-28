"""
Pull Wistia data and land it in S3 as raw JSON files.
=========
Run test locally with:
    $ python src/ingest.py --bucket mvsaquezdataengacademy/data_lake/inbound/wistia_api
Run in AWS Glue with:
    job parameter --bucket mvsaquezdataengacademy
"""

import argparse
import json
from datetime import date, datetime, timedelta, timezone

import boto3
import requests
from urllib3.util.retry import Retry

BASE_URL = "https://api.wistia.com/v1"
MEDIA_IDS = ["8hunphufxp", "9k4tbcdfg0"]
PER_PAGE = (
    100  # API doenst return more than 100 results per page, so we need to paginate
)
LOOKBACK_DAYS = 1  # re-read 1 day before the watermark to catch late events
SECRET_NAME = "wistia/api_token"
PREFIX = "data_lake/inbound/wistia_api/"
STATE_KEY = (
    PREFIX + "state/watermarks.json"
)  # Save the watermark in S3 so we can pick from last time we ran the job
BUCKET_REGION = "us-west-1"


# ----1) Talk to the API
def make_session(token):
    session = requests.Session()
    session.auth = ("api", token)
    retry = Retry(total=3, backoff_factor=2, status_forcelist=[429, 500, 502, 503, 504])
    session.mount("https://", requests.adapters.HTTPAdapter(max_retries=retry))
    return session


def get(session, path, **params):
    r = session.get(f"{BASE_URL}/{path}", params=params, timeout=30)
    if r.status_code == 401:
        raise RuntimeError("Unauthorized. Check your Wistia API token.")
    if r.status_code != 200:
        raise RuntimeError(f"Error {r.status_code} from {r.url}; {r.text}")
    return r.json()


def get_all_pages(session, path, **params):
    rows, page = [], 1
    while True:
        batch = get(session, path, page=page, per_page=PER_PAGE, **params)
        rows += batch
        if len(batch) < PER_PAGE:
            return rows
        page += 1


# ------ 2) Incremental options
def load_state(s3, bucket):
    try:
        body = s3.get_object(Bucket=bucket, Key=STATE_KEY)["Body"].read()
    except s3.exceptions.NoSuchKey:
        return (
            {}
        )  # This is a catch all for the first time the job runs and there is no watermark yet.
    return json.loads(body)


def save_state(s3, bucket, state):
    s3.put_object(
        Bucket=bucket,
        Key=STATE_KEY,
        Body=json.dumps(state, indent=2),
    )


def events_start_date(last_event_at):
    if not last_event_at:
        return None
    return str(date.fromisoformat(last_event_at[:10]) - timedelta(days=LOOKBACK_DAYS))


def newest(old, events):
    """The newest watermark, it never goes back"""
    return max([e["received_at"] for e in events] + [old or ""]) or None


# ----3)  Land files in S3
def land(s3, bucket, entity, media_id, rows, run_at):
    if not rows:
        return
    key = f"{PREFIX}raw/{entity}/ingest_date={run_at:%Y-%m-%d}/{media_id}_{run_at:%H%M%S}.jsonl"
    s3.put_object(Bucket=bucket, Key=key, Body="\n".join(json.dumps(r) for r in rows))


# ---4) Run, all media, save the state/watermark
def run(session, s3, bucket, run_at):
    today = str(run_at.date())
    state = load_state(s3, bucket)

    for media_id in MEDIA_IDS:
        old = state.get(media_id, {})

        media = get(session, f"medias/{media_id}.json")
        if media["updated"] != old.get("media_updated"):
            land(s3, bucket, "medias", media_id, [media], run_at)

        stats = get(session, f"stats/medias/{media_id}.json")
        snapshot = {"media_id": media_id, "snapshot_date": today, **stats}
        land(s3, bucket, "media_stats", media_id, [snapshot], run_at)

        params = {"media_id": media_id}
        start = events_start_date(old.get("last_event_at"))
        if start:
            params.update(start_date=start, end_date=today)
        events = get_all_pages(session, "stats/events.json", **params)
        land(s3, bucket, "events", media_id, events, run_at)
        print(f"{media_id}: {len(events)} events since {start or 'the beginning'}")

        state[media_id] = {
            "media_updated": media["updated"],
            "last_event_at": newest(old.get("last_event_at"), events),
        }

    save_state(s3, bucket, state)  # LAST: only after every media succeeded
    print("state saved:", state)
    return state


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", required=True)
    args, _ = parser.parse_known_args()  # Glue adds arguments of its own: ignore them

    secrets = boto3.client("secretsmanager", region_name=BUCKET_REGION)
    secret = secrets.get_secret_value(SecretId=SECRET_NAME)
    token = json.loads(secret["SecretString"])["WISTIA_API_TOKEN"]

    s3 = boto3.client("s3", region_name=BUCKET_REGION)
    run(make_session(token), s3, args.bucket, datetime.now(timezone.utc))


if __name__ == "__main__":
    main()
