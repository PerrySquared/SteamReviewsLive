import json
import time
from datetime import UTC, datetime

import requests

APPID = 261030  # The Walking Dead: Season Two
URL = f"https://store.steampowered.com/appreviews/{APPID}"

params = {
    "json": 1,
    "filter": "recent",
    "language": "all",
    "review_type": "all",
    "purchase_type": "all",
    "num_per_page": 100,
    "cursor": "*",
}

session = requests.Session()
session.headers.update(
    {
        "User-Agent": "Mozilla/5.0",
    }
)

reviews = []
cursor = "*"
page = 0

while True:
    page += 1
    params["cursor"] = cursor

    print(f"Fetching page {page}...")

    response = session.get(URL, params=params, timeout=30)
    response.raise_for_status()

    data = response.json()
    batch = data.get("reviews", [])

    print(f"  received {len(batch)} reviews")

    if not batch:
        break

    reviews.extend(batch)

    next_cursor = data.get("cursor")

    if not next_cursor or next_cursor == cursor:
        break

    cursor = next_cursor

    time.sleep(0.2)


if not reviews:
    raise RuntimeError("Steam returned no reviews")


oldest = min(reviews, key=lambda review: review["timestamp_created"])

created = datetime.fromtimestamp(
    oldest["timestamp_created"],
    tz=UTC,
)

print()
print("=" * 80)
print("OLDEST AVAILABLE REVIEW")
print("=" * 80)
print(f"Recommendation ID: {oldest['recommendationid']}")
print(f"Created:           {created.isoformat()}")
print()

print(json.dumps(oldest, indent=2, ensure_ascii=False))

print()
print("=" * 80)
print("TOP-LEVEL FIELDS")
print("=" * 80)

for key, value in oldest.items():
    print(f"{key}: {type(value).__name__}")

print()
print("=" * 80)
print("AUTHOR FIELDS")
print("=" * 80)

author = oldest.get("author")

if author is None:
    print("(author missing)")
else:
    for key, value in author.items():
        print(f"{key}: {type(value).__name__}")

print()
print("=" * 80)
print("HARDWARE")
print("=" * 80)

hardware = oldest.get("hardware")

if hardware is None:
    print("(hardware absent)")
else:
    for key, value in hardware.items():
        print(f"{key}: {type(value).__name__}")

print()
print("=" * 80)
print("REACTIONS")
print("=" * 80)

if "reactions" not in oldest:
    print("(reactions field absent)")
else:
    reactions = oldest["reactions"]

    if not reactions:
        print("(empty list)")
    else:
        for reaction in reactions:
            print(reaction)
