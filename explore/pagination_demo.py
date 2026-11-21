"""
Demo/Test for pagination in the Explore API.
"""

import os
import requests
from dotenv import load_dotenv

load_dotenv()  # reads .env file and sets environment variables
TOKEN = os.environ["WISTIA_API_TOKEN"]
MEDIA_ID = (
    "9k4tbcdfg0"  # Media ID for a video with many events to demonstrate pagination
)
PER_PAGE = 50

all_events = []
page = 1
while True:
    r = requests.get(
        "https://api.wistia.com/v1/stats/events.json",
        params={"media_id": MEDIA_ID, "per_page": PER_PAGE, "page": page},
        auth=("api", TOKEN),
        timeout=30,
    )

    r.raise_for_status()
    batch = r.json()
    print(f"page {page}: {len(batch)} events")
    all_events.extend(batch)
    if len(batch) < PER_PAGE:
        break  # No more pages to fetch
    page += 1

unique = {e["event_key"] for e in all_events}
print(f"\nTotal events: {len(all_events)}  unique event_keys: {len(unique)}")
print(
    "newest:", all_events[0]["received_at"], " oldest:", all_events[-1]["received_at"]
)
