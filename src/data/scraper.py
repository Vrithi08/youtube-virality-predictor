"""
YouTube Virality Predictor — Data Scraper
==========================================
Collects trending + non-trending videos with 48-hour view snapshots.

Usage:
    # Step 1: collect videos — resume safely across days
    python scraper.py collect

    # Step 2: snapshot views 48 hrs after collection
    python scraper.py snapshot

    # Step 3: export final labelled dataset
    python scraper.py export

    # Check progress
    python scraper.py status

Setup:
    pip install google-api-python-client pandas python-dotenv tqdm
    Add YOUTUBE_API_KEY=your_key to a .env file (never commit this!)

═══════════════════════════════════════════════════════════════════════
QUOTA BUDGET — YouTube Data API v3 gives 10,000 units/day.

  Operation                   Cost    Where used
  ──────────────────────────  ──────  ──────────────────────────────
  videos.list (any part)         1    trending fetch, stats snapshot
  channels.list (any part)       2    channel stats (batched 50/call)
  search.list (any part)       100    non-trending candidate discovery

  Original problem: trending collection ran 5 regions × 11 categories
  × ~47 unique channels → re-fetched the same ~200 channels 55 times
  each = ~4,700 wasted quota units. Then each search.list costs 100
  units; by the time non-trending started, only ~500 units remained →
  crash after ~5 search calls.

  FIX — three changes that together fit everything in 10,000 units:
  ─────────────────────────────────────────────────────────────────
  1. CHANNEL STAT CACHE  — channels already seen this run are not
     re-fetched. Saves ~4,600 units per run.

  2. TRENDING CAP  — we don't need 2,360 trending videos per day.
     MAX_TRENDING_PER_RUN (default 4,000) caps collection early so the
     saved quota goes to non-trending search calls instead.

  3. QUOTA BUDGET GUARD  — QuotaBudget tracks estimated spend.
     Before every search.list call it checks whether 100 units are
     still available. If not, it stops gracefully (no crash) and logs
     a clear "re-run tomorrow" message. All progress is committed to
     SQLite, so `collect` resumes exactly where it left off.

  4. THREAD-SAFE CONCURRENT COLLECTION — trending and non-trending
     are now collected simultaneously using two threads. Each thread
     has its own DB connection and API client. QuotaBudget and
     ChannelCache are protected by locks to prevent race conditions.

  Revised budget with all fixes (4,000 trending / 6,000 non-trending):
    Trending (4,000 videos):
      ~80 videos.list calls                         ≈    80 units
      ~80 channel batches × 2 (mostly cached)       ≈   160 units
    Non-trending (6,000 target, ~15 pass/search):
      ~34 search.list calls × 100                   ≈ 3,400 units
      ~34 videos.list calls × 1                     ≈    34 units
      ~68 channel batches × 2 (many cached)         ≈   136 units
    ─────────────────────────────────────────────────────────────
    Total                                           ≈ 3,810 units
    Daily buffer remaining                          ≈ 6,190 units
═══════════════════════════════════════════════════════════════════════
"""

import os
import json
import time
import random
import sqlite3
import argparse
import logging
import threading
from datetime import datetime, timezone, timedelta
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

DB_PATH              = "data/raw/videos.db"
SNAPSHOT_DELAY_HOURS = 48
DAILY_QUOTA          = 10_000   # YouTube's free-tier daily limit
QUOTA_SAFETY_BUFFER  = 500      # stop this many units before the hard wall

# 40% trending / 60% non-trending split for 10,000 total target.
MAX_TRENDING_PER_RUN = 4000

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
REGIONS = ["US", "IN", "GB", "CA", "AU"]

# ── Non-trending parameters ───────────────────────────────────────────────────

VIEW_VELOCITY_CAP  = 200   # views/hour ceiling to qualify as "non-trending"
MAX_VIDEO_AGE_DAYS = 7     # only consider videos uploaded in the last N days

NON_TRENDING_KEYWORDS = [
    "vlog", "tutorial", "review", "unboxing", "cooking", "travel",
    "fitness", "study with me", "daily routine", "diy", "haul",
    "podcast", "update", "challenge", "reaction", "photography",
    "drawing", "coding", "gardening", "pets", "music cover",
    "short film", "documentary", "interview", "behind the scenes",
    "first time", "beginner guide", "day in my life", "home tour",
    "budget meal", "night routine", "reading vlog", "language learning",
]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S"
)
log = logging.getLogger(__name__)

# ── Quota budget tracker (thread-safe) ───────────────────────────────────────

class QuotaBudget:
    """
    Thread-safe in-process quota counter.

    Costs (YouTube Data API v3):
        videos.list    → 1 unit
        channels.list  → 2 units
        search.list    → 100 units

    We stop new *search* calls once remaining budget < 100.
    videos.list and channels.list are cheap enough to always allow.

    All public methods are protected by a threading.Lock so both the
    trending and non-trending threads can share a single budget instance
    without race conditions.
    """
    COSTS = {"videos": 1, "channels": 2, "search": 100}

    def __init__(self, daily_quota: int = DAILY_QUOTA,
                 buffer: int = QUOTA_SAFETY_BUFFER):
        self.remaining = daily_quota - buffer
        self._spent    = 0
        self._lock     = threading.Lock()

    def can_afford(self, operation: str) -> bool:
        with self._lock:
            return self.remaining >= self.COSTS.get(operation, 0)

    def charge(self, operation: str, calls: int = 1):
        with self._lock:
            cost            = self.COSTS.get(operation, 0) * calls
            self.remaining -= cost
            self._spent    += cost

    @property
    def spent(self) -> int:
        with self._lock:
            return self._spent

    def __str__(self):
        with self._lock:
            return f"QuotaBudget(spent={self._spent:,}, remaining={self.remaining:,})"


# ── Channel stat cache (thread-safe) ─────────────────────────────────────────

class ChannelCache:
    """
    Avoids re-fetching channel stats for IDs already seen this run.

    Without this, the same ~200 popular channels get fetched once per
    region+category combination — up to 55 times — wasting ~4,600 quota
    units. Protected by a threading.Lock so both threads can safely read
    and write the shared cache.
    """

    def __init__(self):
        self._cache: dict = {}
        self._lock        = threading.Lock()

    def missing(self, channel_ids: list[str]) -> list[str]:
        with self._lock:
            return [cid for cid in channel_ids if cid not in self._cache]

    def update(self, stats: dict):
        with self._lock:
            self._cache.update(stats)

    def lookup(self, channel_ids: list[str]) -> dict:
        with self._lock:
            return {cid: self._cache.get(cid, {}) for cid in channel_ids}


# ── Custom exception ──────────────────────────────────────────────────────────

class QuotaExhausted(Exception):
    """Raised when the daily API quota is confirmed exhausted."""
    pass


# ── Database setup ─────────────────────────────────────────────────────────────

def init_db(db_path: str = DB_PATH) -> sqlite3.Connection:
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS videos (
            video_id               TEXT PRIMARY KEY,
            title                  TEXT,
            description            TEXT,
            tags                   TEXT,
            category_id            TEXT,
            category_name          TEXT,
            duration_seconds       INTEGER,
            upload_datetime        TEXT,
            channel_id             TEXT,
            channel_title          TEXT,
            channel_age_days       INTEGER,
            subscriber_count       INTEGER,
            total_video_count      INTEGER,
            is_trending            INTEGER,
            region                 TEXT,
            collected_at           TEXT,
            views_at_collection    INTEGER,
            likes_at_collection    INTEGER,
            comments_at_collection INTEGER
        );
        CREATE TABLE IF NOT EXISTS snapshots (
            video_id           TEXT,
            snapshot_at        TEXT,
            views              INTEGER,
            likes              INTEGER,
            comments           INTEGER,
            hours_since_upload REAL,
            PRIMARY KEY (video_id, snapshot_at)
        );
    """)
    conn.commit()
    return conn


def new_connection(db_path: str = DB_PATH) -> sqlite3.Connection:
    """
    Open a fresh SQLite connection in WAL mode.
    Each thread must have its own connection — SQLite connections are
    not thread-safe and must not be shared across threads.
    """
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


# ── YouTube API client ─────────────────────────────────────────────────────────

def build_client():
    """
    Build a YouTube API client.
    googleapiclient Resource objects are not thread-safe — each thread
    must call build_client() independently.
    """
    return build("youtube", "v3", developerKey=API_KEY, cache_discovery=False)


def quota_safe_call(fn, budget: QuotaBudget, operation: str,
                    retries: int = 3, backoff: float = 5.0):
    """
    Execute fn(), charging `operation` to `budget`.

    On a real quotaExceeded 403, raises QuotaExhausted immediately —
    retrying is pointless (quota resets at midnight Pacific time).
    On transient rate errors (429 or other 403 sub-codes), retries with
    exponential backoff.
    """
    budget.charge(operation)
    for attempt in range(retries):
        try:
            return fn()
        except HttpError as e:
            code   = e.resp.status
            reason = ""
            try:
                reason = json.loads(e.content)["error"]["errors"][0].get("reason", "")
            except Exception:
                pass

            if code == 403 and reason == "quotaExceeded":
                log.error(
                    "Daily quota exhausted. Progress is saved — "
                    "re-run tomorrow to continue."
                )
                raise QuotaExhausted()
            elif code in (429, 403):
                wait = backoff * (2 ** attempt)
                log.warning(f"Rate error ({code}/{reason}). Waiting {wait:.0f}s…")
                time.sleep(wait)
            else:
                raise
    raise RuntimeError(f"API call failed after {retries} retries")

# ── Helpers ────────────────────────────────────────────────────────────────────

def iso_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def parse_duration(iso_duration: str) -> int:
    import re
    m = re.match(r"PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?", iso_duration)
    if not m:
        return 0
    h, mi, s = (int(x or 0) for x in m.groups())
    return h * 3600 + mi * 60 + s


def channel_age_days(published_at: str) -> int:
    created = datetime.fromisoformat(published_at.replace("Z", "+00:00"))
    return (datetime.now(timezone.utc) - created).days


def get_channel_stats(client, channel_ids: list[str],
                      cache: ChannelCache, budget: QuotaBudget) -> dict:
    """
    Fetch stats for channels NOT already in the cache.
    Channels seen earlier this run are served from cache at zero cost.
    Cache is shared across both threads — a channel fetched by the
    trending thread is immediately available to the non-trending thread.
    """
    missing = cache.missing(channel_ids)
    for i in range(0, len(missing), 50):
        if not budget.can_afford("channels"):
            log.debug("Budget too low for channels.list — serving from cache only.")
            break
        batch = missing[i:i+50]
        resp  = quota_safe_call(
            lambda: client.channels().list(
                part="snippet,statistics",
                id=",".join(batch),
                maxResults=50,
            ).execute(),
            budget, "channels"
        )
        fetched = {
            item["id"]: {
                "channel_age_days":  channel_age_days(item["snippet"]["publishedAt"]),
                "subscriber_count":  int(item["statistics"].get("subscriberCount", 0)),
                "total_video_count": int(item["statistics"].get("videoCount", 0)),
            }
            for item in resp.get("items", [])
        }
        cache.update(fetched)

    return cache.lookup(channel_ids)


def video_rows_from_items(items: list, channel_stats: dict,
                          is_trending: int, region: str) -> list[dict]:
    now  = iso_now()
    rows = []
    for item in items:
        vid_id = item["id"] if isinstance(item["id"], str) else item["id"]["videoId"]
        snip   = item.get("snippet", {})
        stats  = item.get("statistics", {})
        cont   = item.get("contentDetails", {})
        cid    = snip.get("channelId", "")
        ch     = channel_stats.get(cid, {})
        rows.append({
            "video_id":               vid_id,
            "title":                  snip.get("title", ""),
            "description":            snip.get("description", "")[:1000],
            "tags":                   json.dumps(snip.get("tags", [])),
            "category_id":            snip.get("categoryId", ""),
            "category_name":          CATEGORIES.get(snip.get("categoryId", ""), "Other"),
            "duration_seconds":       parse_duration(cont.get("duration", "PT0S")),
            "upload_datetime":        snip.get("publishedAt", ""),
            "channel_id":             cid,
            "channel_title":          snip.get("channelTitle", ""),
            "channel_age_days":       ch.get("channel_age_days", 0),
            "subscriber_count":       ch.get("subscriber_count", 0),
            "total_video_count":      ch.get("total_video_count", 0),
            "is_trending":            is_trending,
            "region":                 region,
            "collected_at":           now,
            "views_at_collection":    int(stats.get("viewCount", 0)),
            "likes_at_collection":    int(stats.get("likeCount", 0)),
            "comments_at_collection": int(stats.get("commentCount", 0)),
        })
    return rows


def insert_videos(conn: sqlite3.Connection, rows: list[dict]) -> int:
    if not rows:
        return 0
    cols         = list(rows[0].keys())
    placeholders = ",".join(["?"] * len(cols))
    sql          = (f"INSERT OR IGNORE INTO videos ({','.join(cols)}) "
                    f"VALUES ({placeholders})")
    cur = conn.executemany(sql, [tuple(r[c] for c in cols) for r in rows])
    conn.commit()
    return cur.rowcount


def _count(conn: sqlite3.Connection, is_trending: int) -> int:
    return conn.execute(
        "SELECT COUNT(*) FROM videos WHERE is_trending=?", (is_trending,)
    ).fetchone()[0]

# ── Collection: trending videos ───────────────────────────────────────────────

def collect_trending(client, conn: sqlite3.Connection,
                     cache: ChannelCache, budget: QuotaBudget):
    """
    Pull trending videos, stopping at MAX_TRENDING_PER_RUN or quota limit.
    Re-running is safe — already-seen video_ids are silently skipped.
    Runs concurrently with collect_non_trending when called from main().
    """
    already = _count(conn, is_trending=1)
    if already >= MAX_TRENDING_PER_RUN:
        log.info(
            f"Trending already at {already} (cap={MAX_TRENDING_PER_RUN}). "
            "Skipping trending collection — quota saved for non-trending."
        )
        return

    log.info(
        f"[trending-thread] Collecting TRENDING videos "
        f"(cap={MAX_TRENDING_PER_RUN}, have={already})…"
    )
    total_inserted = 0
    cap_remaining  = MAX_TRENDING_PER_RUN - already

    try:
        for region in REGIONS:
            if total_inserted >= cap_remaining:
                break
            for cat_id, cat_name in CATEGORIES.items():
                if total_inserted >= cap_remaining:
                    break
                if not budget.can_afford("videos"):
                    log.warning("[trending-thread] Budget exhausted during trending collection.")
                    return

                try:
                    resp = quota_safe_call(
                        lambda: client.videos().list(
                            part="snippet,statistics,contentDetails",
                            chart="mostPopular",
                            regionCode=region,
                            videoCategoryId=cat_id,
                            maxResults=50,
                        ).execute(),
                        budget, "videos"
                    )
                except (HttpError, QuotaExhausted) as e:
                    if isinstance(e, QuotaExhausted):
                        raise
                    log.debug(f"[trending-thread] Skipping {region}/{cat_name}: {e}")
                    continue

                items = resp.get("items", [])
                if not items:
                    continue

                channel_ids = list({i["snippet"]["channelId"] for i in items})
                ch_stats    = get_channel_stats(client, channel_ids, cache, budget)
                rows        = video_rows_from_items(
                    items[:cap_remaining - total_inserted],
                    ch_stats, is_trending=1, region=region
                )
                total_inserted += insert_videos(conn, rows)
                time.sleep(0.1)

    except QuotaExhausted:
        pass

    log.info(
        f"[trending-thread] Done | +{total_inserted} inserted | "
        f"total={_count(conn, 1)} | {budget}"
    )

# ── Non-trending: velocity filter ─────────────────────────────────────────────

def _is_non_trending(item: dict) -> bool:
    """
    True if views/hour < VIEW_VELOCITY_CAP.
    Excludes videos < 1 hour old (no meaningful signal) and
    > MAX_VIDEO_AGE_DAYS old (stale).
    """
    stats = item.get("statistics", {})
    snip  = item.get("snippet", {})
    views = int(stats.get("viewCount", 0))
    pub   = snip.get("publishedAt", "")
    if not pub:
        return False
    hours_old = (
        datetime.now(timezone.utc)
        - datetime.fromisoformat(pub.replace("Z", "+00:00"))
    ).total_seconds() / 3600
    if hours_old < 1 or hours_old > MAX_VIDEO_AGE_DAYS * 24:
        return False
    return (views / hours_old) < VIEW_VELOCITY_CAP

# ── Collection: non-trending videos ──────────────────────────────────────────

def collect_non_trending(client, conn: sqlite3.Connection,
                         cache: ChannelCache, budget: QuotaBudget,
                         target: Optional[int] = None):
    """
    Collect non-trending videos until `target` is reached (default: match
    trending count for a balanced dataset per your chosen ratio).

    Idempotent — re-running resumes from where the previous run stopped.
    Stops gracefully when quota runs out rather than crashing.
    Runs concurrently with collect_trending when called from main().
    """
    trending_count = _count(conn, is_trending=1)
    if target is None:
        target = trending_count

    already_have = _count(conn, is_trending=0)
    needed       = max(0, target - already_have)

    if needed == 0:
        log.info(f"[non-trending-thread] Already at target ({already_have}). Skipping.")
        return

    # Warn if today's remaining budget can't reach the target
    affordable_searches = budget.remaining // 100
    estimated_yield     = affordable_searches * 15  # ~15 pass filter per search
    if estimated_yield < needed:
        log.warning(
            f"[non-trending-thread] Today's quota allows ~{affordable_searches} search calls "
            f"(≈{estimated_yield} videos). Need {needed}. "
            "Will collect as many as possible and resume tomorrow."
        )

    log.info(
        f"[non-trending-thread] Collecting NON-TRENDING | need {needed} more "
        f"(have={already_have}, target={target}) | {budget}"
    )

    start_time = (
        datetime.now(timezone.utc) - timedelta(days=MAX_VIDEO_AGE_DAYS)
    ).strftime("%Y-%m-%dT%H:%M:%SZ")

    pairs = [(kw, r) for kw in NON_TRENDING_KEYWORDS for r in REGIONS]
    random.shuffle(pairs)

    total_inserted = 0
    pbar = tqdm(total=needed, desc="Non-trending videos", unit="vid")

    try:
        for keyword, region in pairs:
            if total_inserted >= needed:
                break

            if not budget.can_afford("search"):
                log.warning(
                    f"[non-trending-thread] Quota budget too low for more search calls. "
                    f"Collected {total_inserted}/{needed} today. "
                    "Re-run tomorrow — `collect` will resume automatically."
                )
                break

            # ── Step 1: search for candidate IDs (100 units) ──────────────
            try:
                search_resp = quota_safe_call(
                    lambda: client.search().list(
                        part="id",
                        type="video",
                        q=keyword,
                        publishedAfter=start_time,
                        order="date",
                        maxResults=50,
                        regionCode=region,
                        safeSearch="none",
                    ).execute(),
                    budget, "search"
                )
            except QuotaExhausted:
                raise
            except HttpError as e:
                log.debug(f"[non-trending-thread] Search failed '{keyword}'/{region}: {e}")
                time.sleep(1)
                continue

            video_ids = [
                item["id"]["videoId"]
                for item in search_resp.get("items", [])
                if item.get("id", {}).get("kind") == "youtube#video"
            ]
            if not video_ids:
                continue

            # ── Step 2: bulk-fetch full stats (1 unit per 50 IDs) ─────────
            full_items = []
            for i in range(0, len(video_ids), 50):
                batch = video_ids[i:i+50]
                resp  = quota_safe_call(
                    lambda: client.videos().list(
                        part="snippet,statistics,contentDetails",
                        id=",".join(batch),
                    ).execute(),
                    budget, "videos"
                )
                full_items.extend(resp.get("items", []))
                time.sleep(0.05)

            # ── Step 3: velocity filter ────────────────────────────────────
            filtered = [item for item in full_items if _is_non_trending(item)]
            if not filtered:
                time.sleep(0.2)
                continue

            # ── Step 4: channel stats (cached — often free) ───────────────
            channel_ids = list({i["snippet"]["channelId"] for i in filtered})
            ch_stats    = get_channel_stats(client, channel_ids, cache, budget)

            # ── Step 5: insert (up to what we still need) ─────────────────
            still_needed = needed - total_inserted
            rows         = video_rows_from_items(
                filtered[:still_needed], ch_stats, is_trending=0, region=region
            )
            inserted        = insert_videos(conn, rows)
            total_inserted += inserted
            pbar.update(inserted)
            time.sleep(0.3)

    except QuotaExhausted:
        pass  # DB already committed; will resume tomorrow

    pbar.close()

    final = _count(conn, is_trending=0)
    log.info(
        f"[non-trending-thread] Done | +{total_inserted} today | "
        f"total={final}/{target} | {budget}"
    )
    if final < target:
        log.info(
            f"Still need {target - final} more. "
            "Re-run `collect` tomorrow — it resumes automatically."
        )

# ── Snapshot: re-fetch view counts at T+48hr ──────────────────────────────────

def take_snapshots(conn: sqlite3.Connection, client, budget: QuotaBudget):
    log.info("Taking 48-hour snapshots…")
    cutoff = datetime.now(timezone.utc)

    rows = conn.execute("""
        SELECT v.video_id, v.upload_datetime
        FROM videos v
        LEFT JOIN snapshots s ON v.video_id = s.video_id
        WHERE s.video_id IS NULL
          AND (julianday('now') - julianday(v.collected_at)) * 24 >= ?
    """, (SNAPSHOT_DELAY_HOURS,)).fetchall()

    if not rows:
        log.info("No videos ready for snapshotting yet.")
        return

    video_ids    = [r[0] for r in rows]
    upload_times = {r[0]: r[1] for r in rows}
    log.info(f"Snapshotting {len(video_ids)} videos…")

    snapshot_rows = []
    now_str       = iso_now()

    try:
        for i in tqdm(range(0, len(video_ids), 50), desc="Snapshot batches"):
            batch = video_ids[i:i+50]
            resp  = quota_safe_call(
                lambda: client.videos().list(
                    part="statistics",
                    id=",".join(batch),
                ).execute(),
                budget, "videos"
            )
            for item in resp.get("items", []):
                vid_id    = item["id"]
                stats     = item.get("statistics", {})
                upload_dt = datetime.fromisoformat(
                    upload_times[vid_id].replace("Z", "+00:00")
                )
                snapshot_rows.append((
                    vid_id, now_str,
                    int(stats.get("viewCount", 0)),
                    int(stats.get("likeCount", 0)),
                    int(stats.get("commentCount", 0)),
                    round((cutoff - upload_dt).total_seconds() / 3600, 2),
                ))
            time.sleep(0.1)
    except QuotaExhausted:
        log.warning("Quota exhausted mid-snapshot — partial progress saved.")

    conn.executemany(
        """INSERT OR IGNORE INTO snapshots
           (video_id, snapshot_at, views, likes, comments, hours_since_upload)
           VALUES (?,?,?,?,?,?)""",
        snapshot_rows
    )
    conn.commit()
    log.info(f"Saved {len(snapshot_rows)} snapshots | {budget}")

# ── Export ────────────────────────────────────────────────────────────────────

def export_dataset(conn: sqlite3.Connection,
                   out_path: str = "data/processed/videos_labelled.csv"):
    df = pd.read_sql_query("""
        SELECT
            v.*,
            s.views    AS views_at_snapshot,
            s.likes    AS likes_at_snapshot,
            s.comments AS comments_at_snapshot,
            s.hours_since_upload,
            MAX(0, s.views - v.views_at_collection) AS views_48hr
        FROM videos v
        INNER JOIN snapshots s ON v.video_id = s.video_id
        ORDER BY v.collected_at DESC
    """, conn)
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    df.to_csv(out_path, index=False)
    log.info(f"Exported {len(df)} labelled videos → {out_path}")
    log.info(f"  Trending:          {df['is_trending'].sum()}")
    log.info(f"  Non-trending:      {(~df['is_trending'].astype(bool)).sum()}")
    log.info(f"  Median views_48hr: {df['views_48hr'].median():,.0f}")
    return df

# ── Status ────────────────────────────────────────────────────────────────────

def show_status(conn: sqlite3.Connection):
    total    = conn.execute("SELECT COUNT(*) FROM videos").fetchone()[0]
    trending = _count(conn, is_trending=1)
    non_t    = _count(conn, is_trending=0)
    snapped  = conn.execute("SELECT COUNT(*) FROM snapshots").fetchone()[0]
    ready    = conn.execute("""
        SELECT COUNT(*) FROM videos v
        LEFT JOIN snapshots s ON v.video_id = s.video_id
        WHERE s.video_id IS NULL
          AND (julianday('now') - julianday(v.collected_at)) * 24 >= ?
    """, (SNAPSHOT_DELAY_HOURS,)).fetchone()[0]

    ratio = (non_t / trending) if trending else 0
    print(f"\n{'─'*46}")
    print(f"  Videos collected     : {total:,}")
    print(f"    ├─ Trending         : {trending:,}  (cap={MAX_TRENDING_PER_RUN})")
    print(f"    └─ Non-trending     : {non_t:,}")
    print(f"  Balance ratio        : {ratio:.2f}  (target ≈ 1.50 for 40/60 split)")
    print(f"  Snapshots taken      : {snapped:,}")
    print(f"  Ready to snapshot    : {ready:,}")
    print(f"  Fully labelled       : {snapped:,}")
    print(f"{'─'*46}\n")

# ── CLI ────────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="YouTube Virality Scraper")
    parser.add_argument("command",
                        choices=["collect", "snapshot", "export", "status"])
    parser.add_argument("--db",     default=DB_PATH)
    parser.add_argument("--out",    default="data/processed/videos_labelled.csv")
    parser.add_argument("--target", type=int, default=6000,
                        help="Non-trending target count (default: 6000 for 40/60 split)")
    args = parser.parse_args()

    # Main connection for status/export/snapshot
    conn_main = init_db(args.db)

    budget = QuotaBudget()
    cache  = ChannelCache()

    try:
        if args.command == "collect":
            # Each thread needs its own DB connection and API client.
            # SQLite connections and googleapiclient Resources are not
            # thread-safe and must never be shared across threads.
            conn_trend  = new_connection(args.db)
            conn_nontr  = new_connection(args.db)
            client_trend = build_client()
            client_nontr = build_client()

            t1 = threading.Thread(
                target=collect_trending,
                args=(client_trend, conn_trend, cache, budget),
                name="trending-thread",
                daemon=True,
            )
            t2 = threading.Thread(
                target=collect_non_trending,
                args=(client_nontr, conn_nontr, cache, budget),
                kwargs={"target": args.target},
                name="non-trending-thread",
                daemon=True,
            )

            log.info("Starting trending and non-trending collection concurrently…")
            t1.start()
            t2.start()
            t1.join()
            t2.join()
            log.info("Both threads finished.")

            conn_trend.close()
            conn_nontr.close()

            show_status(conn_main)

        elif args.command == "snapshot":
            take_snapshots(conn_main, build_client(), budget)
            show_status(conn_main)

        elif args.command == "export":
            export_dataset(conn_main, args.out)

        elif args.command == "status":
            show_status(conn_main)

    except QuotaExhausted:
        log.error("Quota exhausted — all progress saved. Re-run tomorrow.")
        show_status(conn_main)
    finally:
        conn_main.close()


if __name__ == "__main__":
    main()