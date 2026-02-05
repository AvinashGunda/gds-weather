#!/usr/bin/env python3

import time
import json
import random
import string
import uuid
from datetime import datetime
from google.cloud import storage

# ─────────────────────────── CONFIG ─────────────────────────── #

PROJECT_ID      = "mythic-aloe-457912-d5"
BUCKET_NAME     = "yt-iceberg-warehouse"   # you must have already created this bucket
INCOMING_PREFIX = "incoming"               # base folder under which we write our files

# how often to emit a snapshot (in seconds)
SNAPSHOT_INTERVAL = 60

# number of random engagement events per cycle
ENG_EVENTS_PER_SNAPSHOT = 500

# static lists for data generation
REGIONS    = ["US", "IN", "GB", "CA", "AU", "DE", "FR", "JP"]
NUM_VIDEOS = 200
VIDEO_IDS  = [f"video_{uuid.uuid4().hex[:8]}" for _ in range(NUM_VIDEOS)]
USER_IDS   = [f"user_{i:04d}" for i in range(1, 1001)]
ENG_TYPES  = ["view", "like", "dislike", "comment", "share"]

# initialize GCS client once
client = storage.Client(project=PROJECT_ID)
bucket = client.bucket(BUCKET_NAME)


# ─────────────────────── EVENT GENERATORS ─────────────────────── #

def gen_trend_snapshot():
    """Produce one snapshot of top‐10 per region."""
    ts = datetime.utcnow().isoformat() + "Z"
    out = []
    for region in REGIONS:
        top10 = random.sample(VIDEO_IDS, k=10)
        for rank, vid in enumerate(top10, start=1):
            views    = random.randint(10_000, 1_000_000)
            likes    = random.randint(0, views // 2)
            dislikes = random.randint(0, max(1, likes // 10))
            comments = random.randint(0, max(1, likes // 5))
            out.append({
                "type":          "trend_update",
                "region":        region,
                "video_id":      vid,
                "rank":          rank,
                "view_count":    views,
                "like_count":    likes,
                "dislike_count": dislikes,
                "comment_count": comments,
                "ts":            ts
            })
    return out

def gen_engagement_events():
    """Produce a burst of random engagement events."""
    ts = datetime.utcnow().isoformat() + "Z"
    evs = []
    for _ in range(ENG_EVENTS_PER_SNAPSHOT):
        vid    = random.choice(VIDEO_IDS)
        region = random.choice(REGIONS)
        user   = random.choice(USER_IDS)
        etype  = random.choice(ENG_TYPES)
        ev = {
            "type":        "engagement",
            "video_id":    vid,
            "region":      region,
            "user_id":     user,
            "event_type":  etype,
            "ts":          ts
        }
        if etype == "comment":
            ev["comment_text"] = "".join(
                random.choices(string.ascii_letters + " ", 
                               k=random.randint(20,100))
            )
        evs.append(ev)
    return evs


# ─────────────────────── GCS WRITE UTILS ─────────────────────── #

def write_json_to_gcs(records, subfolder):
    """
    Write a list of dicts as a newline-delimited JSON file into:
      gs://BUCKET_NAME/incoming/{subfolder}/{subfolder}_{timestamp}.json
    """
    ts = datetime.utcnow().strftime("%Y%m%dT%H%M%S")
    path = f"{INCOMING_PREFIX}/{subfolder}/{subfolder}_{ts}.json"
    blob = bucket.blob(path)
    payload = "\n".join(json.dumps(r) for r in records)
    blob.upload_from_string(payload, content_type="application/json")
    print(f"[{datetime.utcnow().isoformat()}] Wrote {len(records)} records to gs://{BUCKET_NAME}/{path}")


# ──────────────────────────── MAIN LOOP ──────────────────────────── #

def run():
    print("Starting file‐based YouTube mock publisher…")
    while True:
        # 1) write one trend snapshot
        write_json_to_gcs(gen_trend_snapshot(), "trend_updates")
        # 2) write one batch of engagement events
        write_json_to_gcs(gen_engagement_events(), "engagement_events")
        # 3) pause until next cycle
        time.sleep(SNAPSHOT_INTERVAL)


if __name__ == "__main__":
    run()