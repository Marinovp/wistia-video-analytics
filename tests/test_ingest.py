"""Tests for ingest.py. No network and no AWS: the API and S3 are faked."""

import io
import json
from datetime import datetime, timezone

import pytest

import ingest

RUN_AT = datetime(2026, 11, 22, 6, 0, 0, tzinfo=timezone.utc)


class FakeResponse:
    def __init__(self, status_code, payload, url="https://api.wistia.com/v1/x"):
        self.status_code, self.payload, self.url = status_code, payload, url
        self.text = json.dumps(payload)

    def json(self):
        return self.payload


class FakeWistia:
    """Pretends to be a requests.Session talking to Wistia. Records every call."""

    def __init__(self, events=None, fail_on=None):
        self.events = (
            events
            if events is not None
            else [{"event_key": "e1", "received_at": "2026-11-21T10:00:00.000Z"}]
        )
        self.fail_on = fail_on
        self.calls = []

    def get(self, url, params=None, timeout=None):
        self.calls.append((url, params))
        if self.fail_on and self.fail_on in url:
            return FakeResponse(500, {"error": "Wistia is down"}, url)
        if url.endswith("stats/events.json"):
            return FakeResponse(200, self.events if params["page"] == 1 else [], url)
        if "/stats/medias/" in url:
            return FakeResponse(200, {"play_count": 3, "play_rate": 0.3}, url)
        return FakeResponse(
            200, {"hashed_id": "x", "updated": "2026-06-01T00:00:00+00:00"}, url
        )


class FakeS3:
    """Pretends to be boto3's S3 client. Keeps the 'files' in a dict."""

    class exceptions:
        class NoSuchKey(Exception):
            pass

    def __init__(self):
        self.files = {}

    def put_object(self, Bucket, Key, Body):
        self.files[Key] = Body

    def get_object(self, Bucket, Key):
        if Key not in self.files:
            raise self.exceptions.NoSuchKey(Key)
        return {"Body": io.BytesIO(self.files[Key].encode())}


def event_calls(api):
    return [params for url, params in api.calls if url.endswith("stats/events.json")]


# ---------- pagination ----------
def test_get_all_pages_stops_at_the_short_page():
    pages = [
        [{"i": n} for n in range(100)],
        [{"i": n} for n in range(100)],
        [{"i": "last"}],
    ]

    class Paged(FakeWistia):
        def get(self, url, params=None, timeout=None):
            self.calls.append((url, params))
            return FakeResponse(200, pages[params["page"] - 1])

    api = Paged()
    assert len(ingest.get_all_pages(api, "stats/events.json", media_id="m")) == 201
    assert [p["page"] for _, p in api.calls] == [1, 2, 3]


def test_401_gives_a_clear_message():
    class BadToken(FakeWistia):
        def get(self, url, params=None, timeout=None):
            return FakeResponse(401, {})

    with pytest.raises(RuntimeError, match="Check your Wistia API token"):
        ingest.get(BadToken(), "medias/x.json")


# ---------- watermark helpers ----------
def test_events_start_date():
    assert ingest.events_start_date(None) is None  # first run
    assert ingest.events_start_date("2026-11-21T13:56:21.000Z") == "2026-11-20"


def test_watermark_never_moves_backwards():
    old = "2026-11-21T13:56:21.000Z"
    assert ingest.newest(old, [{"received_at": "2026-11-01T00:00:00.000Z"}]) == old
    assert (
        ingest.newest(old, [{"received_at": "2026-11-22T08:00:00.000Z"}])
        == "2026-11-22T08:00:00.000Z"
    )
    assert ingest.newest(None, []) is None


# ---------- whole runs ----------
def test_first_run_fetches_everything_and_saves_state():
    api, s3 = FakeWistia(), FakeS3()
    ingest.run(api, s3, "bucket", RUN_AT)

    assert all("start_date" not in p for p in event_calls(api))  # full backfill
    state = json.loads(s3.files[ingest.STATE_KEY])
    assert state["8hunphufxp"]["last_event_at"] == "2026-11-21T10:00:00.000Z"
    assert (
        ingest.PREFIX + "raw/events/ingest_date=2026-11-22/8hunphufxp_060000.jsonl"
        in s3.files
    )


def test_second_run_is_incremental():
    s3 = FakeS3()
    ingest.run(FakeWistia(), s3, "bucket", RUN_AT)
    api = FakeWistia(events=[])
    ingest.run(api, s3, "bucket", RUN_AT.replace(hour=7))

    assert {p["start_date"] for p in event_calls(api)} == {
        "2026-11-20"
    }  # watermark - 1 day
    assert not any(
        k.startswith(ingest.PREFIX + "raw/medias/") and k.endswith("070000.jsonl")
        for k in s3.files
    )
    state = json.loads(s3.files[ingest.STATE_KEY])  # nothing new:
    assert state["8hunphufxp"]["last_event_at"] == "2026-11-21T10:00:00.000Z"  # kept


def test_failed_run_does_not_save_state():
    """The golden rule: if the 2nd video fails, the watermark must not move."""
    s3 = FakeS3()
    with pytest.raises(RuntimeError, match="500"):
        ingest.run(FakeWistia(fail_on="9k4tbcdfg0"), s3, "bucket", RUN_AT)
    assert ingest.STATE_KEY not in s3.files
