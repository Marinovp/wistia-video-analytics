"""
Step 1: Call each endpoint in the Explore API and retrieve the data.
"""

import json
import os
from datetime import datetime, date, timedelta
from os import path
from pathlib import Path

import requests
from dotenv import load_dotenv

load_dotenv()  # reads .env file and sets environment variables
TOKEN = os.environ["WISTIA_API_TOKEN"]
BASE = "https://api.wistia.com/v1"
MEDIA_ID = "8hunphufxp"  # Replace with your actual media ID
OUT = Path("data/samples")
OUT.mkdir(parents=True, exist_ok=True)

week_ago = date.today() - timedelta(days=7)
ENDPOINT = {
    "media": (f"medias/{MEDIA_ID}.json", {}),
    "media_stats": (f"stats/medias/{MEDIA_ID}.json", {}),
    "media_by_date": (
        f"stats/medias/{MEDIA_ID}/by_date.json",
        {"start_date": week_ago, "end_date": date.today().isoformat()},
    ),
    "events_date": (
        "stats/events.json",
        {"media_id": MEDIA_ID, "per_page": 5, "page": 1},
    ),
}


for name, (path, params) in ENDPOINT.items():
    # auth=("api", TOKEN) is HTTP Basic Auth: username "api", password = token
    r = requests.get(f"{BASE}/{path}", params=params, auth=("api", TOKEN), timeout=30)
    print(f"\n{name}: HTTP {r.status_code} {r.url}")
    r.raise_for_status()
    data = r.json()
    (OUT / f"{name}.json").write_text(json.dumps(data, indent=2))
    first = data[0] if isinstance(data, list) and data else data
    size = f" of {len(data)} items" if isinstance(data, list) else ""
    print(f"    returns a {type(data).__name__}{size}")
    print(
        f"    fields: ", ", ".join(first.keys()) if isinstance(first, dict) else first
    )
