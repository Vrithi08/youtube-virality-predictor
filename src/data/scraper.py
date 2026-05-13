"""
YouTube Virality Predictor — Data Scraper
==========================================
Collects trending + non-trending videos with 48-hour view snapshots.

Usage:
    # Step 1: collect videos (run daily for 5–7 days)
    python scraper.py collect

    # Step 2: snapshot views 48 hrs after collection
    python scraper.py snapshot

    # Step 3: export final labelled dataset
    python scraper.py export

Setup:
    pip install google-api-python-client pandas python-dotenv tqdm
    Add YOUTUBE_API_KEY=your_key to a .env file (never commit this!)
"""

import os
import json
import time
import sqlite3
import argparse
import logging
from datetime import datetime, timezone
from typing import Optional

import pandas as pd
from dotenv import load_dotenv
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from tqdm import tqdm

# ── Config ────────────────────────────────────────────────────────────────────

load_dotenv()

API_KEY = os.getenv("YOUTUBE_API_KEY")
if not API_KEY:
    raise EnvironmentError("Missing YOUTUBE_API_KEY in .env file")

DB_PATH = "data/raw/videos.db"
SNAPSHOT_DELAY_HOURS = 48

# YouTube category IDs to scrape (covers most viral content)
CATEGORIES = {
    "1":  "Film & Animation",
    "10": "Music",
    "17": "Sports",
    "20": "Gaming",
    "22": "People & Blogs",
    "23": "Comedy",
    "24": "Entertainment",
    "25": "News & Politics",
    "26": "Howto & Style",
    "27": "Education",
    "28": "Science & Technology",
}

# Regions to pull trending from (adds diversity)
REGIONS = ["US", "IN", "GB", "CA", "AU"]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S"
)
log = logging.getLogger(__name__)


# ── Database setup ─────────────────────────────────────────────────────────────

def init_db(db_path: str = DB_PATH) -> sqlite3.Connection:
    """Create SQLite tables if they don't exist."""
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode=WAL")  # faster concurrent writes

    conn.executescript("""
        CREATE TABLE IF NOT EXISTS videos (
            video_id            TEXT PRIMARY KEY,
            title               TEXT,
            description         TEXT,
            tags                TEXT,          -- JSON array as string
            category_id         TEXT,
            category_name       TEXT,
            duration_seconds    INTEGER,
            upload_datetime     TEXT,          -- ISO8601 UTC
            channel_id          TEXT,
            channel_title       TEXT,
            channel_age_days    INTEGER,
            subscriber_count    INTEGER,
            total_video_count   INTEGER,
            is_trending         INTEGER,       -- 1 = trending, 0 = non-trending
            region              TEXT,
            collected_at        TEXT,          -- when we first saw this video
            views_at_collection INTEGER,
            likes_at_collection INTEGER,
            comments_at_collection INTEGER
        );

        CREATE TABLE IF NOT EXISTS snapshots (
            video_id        TEXT,
            snapshot_at     TEXT,             -- ISO8601 UTC
            views           INTEGER,
            likes           INTEGER,
            comments        INTEGER,
            hours_since_upload REAL,
            PRIMARY KEY (video_id, snapshot_at)
        );
    """)
    conn.commit()
    return conn


# ── YouTube API client ─────────────────────────────────────────────────────────

def build_client():
    return build("youtube", "v3", developerKey=API_KEY, cache_discovery=False)


def quota_safe_call(fn, retries: int = 3, backoff: float = 5.0):
    """Retry API calls with exponential backoff on quota/rate errors."""
    for attempt in range(retries):
        try:
            return fn()
        except HttpError as e:
            code = e.resp.status
            if code == 429 or code == 403:
                wait = backoff * (2 ** attempt)
                log.warning(f"Quota/rate error ({code}). Waiting {wait:.0f}s...")
                time.sleep(wait)
            else:
                raise
    raise RuntimeError(f"Failed after {retries} retries")


# ── Helpers ────────────────────────────────────────────────────────────────────

def iso_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def parse_duration(iso_duration: str) -> int:
    """Convert ISO 8601 duration (PT4M13S) to total seconds."""
    import re
    match = re.match(r"PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?", iso_duration)
    if not match:
        return 0
    h, m, s = (int(x or 0) for x in match.groups())
    return h * 3600 + m * 60 + s


def channel_age_days(published_at: str) -> int:
    """Days between channel creation and now."""
    created = datetime.fromisoformat(published_at.replace("Z", "+00:00"))
    return (datetime.now(timezone.utc) - created).days


def get_channel_stats(client, channel_ids: list[str]) -> dict:
    """Batch-fetch channel statistics (max 50 per call)."""
    stats = {}
    for i in range(0, len(channel_ids), 50):
        batch = channel_ids[i:i+50]
        resp = quota_safe_call(lambda: client.channels().list(
            part="snippet,statistics",
            id=",".join(batch),
            maxResults=50
        ).execute())
        for item in resp.get("items", []):
            cid = item["id"]
            stats[cid] = {
                "channel_age_days": channel_age_days(
                    item["snippet"]["publishedAt"]
                ),
                "subscriber_count": int(
                    item["statistics"].get("subscriberCount", 0)
                ),
                "total_video_count": int(
                    item["statistics"].get("videoCount", 0)
                ),
            }
    return stats


def video_rows_from_items(items: list, channel_stats: dict,
                          is_trending: int, region: str) -> list[dict]:
    """Parse raw API items into flat dicts ready for the DB."""
    rows = []
    now = iso_now()
    for item in items:
        vid_id = item["id"] if isinstance(item["id"], str) else item["id"]["videoId"]
        snip = item.get("snippet", {})
        stats = item.get("statistics", {})
        content = item.get("contentDetails", {})
        cid = snip.get("channelId", "")
        ch = channel_stats.get(cid, {})

        rows.append({
            "video_id":             vid_id,
            "title":                snip.get("title", ""),
            "description":          snip.get("description", "")[:1000],
            "tags":                 json.dumps(snip.get("tags", [])),
            "category_id":          snip.get("categoryId", ""),
            "category_name":        CATEGORIES.get(snip.get("categoryId", ""), "Other"),
            "duration_seconds":     parse_duration(content.get("duration", "PT0S")),
            "upload_datetime":      snip.get("publishedAt", ""),
            "channel_id":           cid,
            "channel_title":        snip.get("channelTitle", ""),
            "channel_age_days":     ch.get("channel_age_days", 0),
            "subscriber_count":     ch.get("subscriber_count", 0),
            "total_video_count":    ch.get("total_video_count", 0),
            "is_trending":          is_trending,
            "region":               region,
            "collected_at":         now,
            "views_at_collection":  int(stats.get("viewCount", 0)),
            "likes_at_collection":  int(stats.get("likeCount", 0)),
            "comments_at_collection": int(stats.get("commentCount", 0)),
        })
    return rows


def insert_videos(conn: sqlite3.Connection, rows: list[dict]):
    """Insert rows, skipping duplicates."""
    if not rows:
        return
    cols = list(rows[0].keys())
    placeholders = ",".join(["?"] * len(cols))
    sql = f"INSERT OR IGNORE INTO videos ({','.join(cols)}) VALUES ({placeholders})"
    conn.executemany(sql, [tuple(r[c] for c in cols) for r in rows])
    conn.commit()


# ── Collection: trending videos ───────────────────────────────────────────────

def collect_trending(client, conn: sqlite3.Connection,
                     max_per_region: int = 50):
    """
    Pull trending videos across all regions and categories.
    YouTube allows max 50 per call; costs 1 quota unit per call.
    """
    log.info("Collecting TRENDING videos...")
    total = 0

    for region in tqdm(REGIONS, desc="Regions"):
        for cat_id, cat_name in CATEGORIES.items():
            try:
                resp = quota_safe_call(lambda: client.videos().list(
                    part="snippet,statistics,contentDetails",
                    chart="mostPopular",
                    regionCode=region,
                    videoCategoryId=cat_id,
                    maxResults=max_per_region,
                ).execute())
            except HttpError as e:
                # Some category+region combos aren't supported — skip them
                log.debug(f"Skipping {region}/{cat_name}: {e}")
                continue

            items = resp.get("items", [])
            if not items:
                continue

            channel_ids = list({i["snippet"]["channelId"] for i in items})
            ch_stats = get_channel_stats(client, channel_ids)
            rows = video_rows_from_items(items, ch_stats, is_trending=1, region=region)
            insert_videos(conn, rows)
            total += len(rows)
            time.sleep(0.1)  # gentle rate limiting

    log.info(f"Trending: inserted {total} videos (duplicates skipped)")


# ── Collection: non-trending videos ──────────────────────────────────────────

def collect_non_trending(client, conn: sqlite3.Connection,
                         per_category: int = 20):
    """
    Pull recent non-trending videos to form the negative class.
    Strategy: search for videos uploaded today, sorted by date (not relevance).
    These start with few views and most will stay non-viral — that's what we want.
    """
    log.info("Collecting NON-TRENDING videos...")
    total = 0
    today = datetime.now(timezone.utc).strftime("%Y-%m-%dT00:00:00Z")

    for cat_id, cat_name in tqdm(CATEGORIES.items(), desc="Categories"):
        try:
            # Search returns videoIds; we then fetch full stats in a second call
            search_resp = quota_safe_call(lambda: client.search().list(
                part="id,snippet",
                type="video",
                videoCategoryId=cat_id,
                publishedAfter=today,
                order="date",          # newest first, not by views
                maxResults=per_category,
                regionCode="US",
            ).execute())
        except HttpError as e:
            log.debug(f"Search failed for {cat_name}: {e}")
            continue

        items = search_resp.get("items", [])
        if not items:
            continue

        # Enrich with full stats (search only returns snippets)
        video_ids = [i["id"]["videoId"] for i in items if "videoId" in i.get("id", {})]
        if not video_ids:
            continue

        stats_resp = quota_safe_call(lambda: client.videos().list(
            part="snippet,statistics,contentDetails",
            id=",".join(video_ids),
        ).execute())

        full_items = stats_resp.get("items", [])
        channel_ids = list({i["snippet"]["channelId"] for i in full_items})
        ch_stats = get_channel_stats(client, channel_ids)
        rows = video_rows_from_items(full_items, ch_stats, is_trending=0, region="US")
        insert_videos(conn, rows)
        total += len(rows)
        time.sleep(0.2)

    log.info(f"Non-trending: inserted {total} videos")


# ── Snapshot: re-fetch view counts at T+48hr ──────────────────────────────────

def take_snapshots(conn: sqlite3.Connection, client):
    """
    For every video collected 48+ hours ago that hasn't been snapshotted yet,
    re-fetch current stats and store a snapshot row.
    This gives us the 48-hour view velocity — our actual target label.
    """
    log.info("Taking 48-hour snapshots...")

    cutoff = datetime.now(timezone.utc)

    # Find videos collected >= 48 hours ago with no snapshot yet
    query = """
        SELECT v.video_id, v.upload_datetime, v.collected_at
        FROM videos v
        LEFT JOIN snapshots s ON v.video_id = s.video_id
        WHERE s.video_id IS NULL
          AND (julianday('now') - julianday(v.collected_at)) * 24 >= ?
    """
    rows = conn.execute(query, (SNAPSHOT_DELAY_HOURS,)).fetchall()

    if not rows:
        log.info("No videos ready for snapshotting yet.")
        return

    video_ids = [r[0] for r in rows]
    upload_times = {r[0]: r[1] for r in rows}
    log.info(f"Snapshotting {len(video_ids)} videos...")

    snapshot_rows = []
    now_str = iso_now()

    # Batch in groups of 50
    for i in tqdm(range(0, len(video_ids), 50), desc="Snapshot batches"):
        batch = video_ids[i:i+50]
        resp = quota_safe_call(lambda: client.videos().list(
            part="statistics",
            id=",".join(batch),
        ).execute())

        for item in resp.get("items", []):
            vid_id = item["id"]
            stats = item.get("statistics", {})
            upload_dt = datetime.fromisoformat(
                upload_times[vid_id].replace("Z", "+00:00")
            )
            hours_since = (cutoff - upload_dt).total_seconds() / 3600

            snapshot_rows.append((
                vid_id,
                now_str,
                int(stats.get("viewCount", 0)),
                int(stats.get("likeCount", 0)),
                int(stats.get("commentCount", 0)),
                round(hours_since, 2),
            ))
        time.sleep(0.1)

    conn.executemany(
        """INSERT OR IGNORE INTO snapshots
           (video_id, snapshot_at, views, likes, comments, hours_since_upload)
           VALUES (?,?,?,?,?,?)""",
        snapshot_rows
    )
    conn.commit()
    log.info(f"Saved {len(snapshot_rows)} snapshots")


# ── Export: final labelled dataset ────────────────────────────────────────────

def export_dataset(conn: sqlite3.Connection,
                   out_path: str = "data/processed/videos_labelled.csv"):
    """
    Join videos with their 48-hour snapshot to produce the final ML dataset.
    Target column: views_48hr (views at snapshot minus views at collection).
    """
    query = """
        SELECT
            v.*,
            s.views        AS views_at_snapshot,
            s.likes        AS likes_at_snapshot,
            s.comments     AS comments_at_snapshot,
            s.hours_since_upload,
            MAX(0, s.views - v.views_at_collection) AS views_48hr
        FROM videos v
        INNER JOIN snapshots s ON v.video_id = s.video_id
        ORDER BY v.collected_at DESC
    """
    df = pd.read_sql_query(query, conn)
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    df.to_csv(out_path, index=False)

    log.info(f"Exported {len(df)} labelled videos → {out_path}")
    log.info(f"  Trending:     {df['is_trending'].sum()}")
    log.info(f"  Non-trending: {(~df['is_trending'].astype(bool)).sum()}")
    log.info(f"  Median views_48hr: {df['views_48hr'].median():,.0f}")
    return df


# ── Status: show DB summary ────────────────────────────────────────────────────

def show_status(conn: sqlite3.Connection):
    total = conn.execute("SELECT COUNT(*) FROM videos").fetchone()[0]
    snapped = conn.execute("SELECT COUNT(*) FROM snapshots").fetchone()[0]
    ready = conn.execute(
        """SELECT COUNT(*) FROM videos v
           LEFT JOIN snapshots s ON v.video_id = s.video_id
           WHERE s.video_id IS NULL
             AND (julianday('now') - julianday(v.collected_at)) * 24 >= ?""",
        (SNAPSHOT_DELAY_HOURS,)
    ).fetchone()[0]

    print(f"\n{'─'*40}")
    print(f"  Videos collected : {total:,}")
    print(f"  Snapshots taken  : {snapped:,}")
    print(f"  Ready to snapshot: {ready:,}")
    print(f"  Labelled (both)  : {snapped:,}")
    print(f"{'─'*40}\n")


# ── CLI ────────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="YouTube Virality Scraper")
    parser.add_argument("command", choices=["collect", "snapshot", "export", "status"],
                        help="collect=fetch new videos | snapshot=48hr re-fetch | export=save CSV | status=DB summary")
    parser.add_argument("--db", default=DB_PATH, help="SQLite DB path")
    parser.add_argument("--out", default="data/processed/videos_labelled.csv",
                        help="Output CSV path (export only)")
    args = parser.parse_args()

    conn = init_db(args.db)
    client = build_client()

    if args.command == "collect":
        collect_trending(client, conn)
        collect_non_trending(client, conn)
        show_status(conn)

    elif args.command == "snapshot":
        take_snapshots(conn, client)
        show_status(conn)

    elif args.command == "export":
        export_dataset(conn, args.out)

    elif args.command == "status":
        show_status(conn)

    conn.close()


if __name__ == "__main__":
    main()