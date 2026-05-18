import sqlite3

# Connect to the database
conn = sqlite3.connect("data/raw/videos.db")
cursor = conn.cursor()

# Total videos
cursor.execute("SELECT COUNT(*) FROM videos;")
total_videos = cursor.fetchone()[0]
print(f"Total videos in database: {total_videos}")

# Trending videos
cursor.execute("SELECT COUNT(*) FROM videos WHERE is_trending = 1;")
trending_videos = cursor.fetchone()[0]
print(f"Trending videos: {trending_videos}")

# Non-trending videos
cursor.execute("SELECT COUNT(*) FROM videos WHERE is_trending = 0;")
non_trending_videos = cursor.fetchone()[0]
print(f"Non-trending videos: {non_trending_videos}")

# Non-trending videos per region
cursor.execute("""
    SELECT region, COUNT(*)
    FROM videos
    WHERE is_trending = 0
    GROUP BY region;
""")
non_trending_per_region = cursor.fetchall()
print("\nNon-trending videos per region:")
for region, count in non_trending_per_region:
    print(f"{region}: {count}")

# Trending videos per region
cursor.execute("""
    SELECT region, COUNT(*)
    FROM videos
    WHERE is_trending = 1
    GROUP BY region;
""")
trending_per_region = cursor.fetchall()
print("\nTrending videos per region:")
for region, count in trending_per_region:
    print(f"{region}: {count}")

# Videos ready for snapshotting
cursor.execute("""
    SELECT COUNT(*)
    FROM videos v
    LEFT JOIN snapshots s ON v.video_id = s.video_id
    WHERE s.video_id IS NULL
      AND (julianday('now') - julianday(v.collected_at)) * 24 >= 48;
""")
ready_for_snapshot = cursor.fetchone()[0]
print(f"\nVideos ready for snapshotting: {ready_for_snapshot}")

# Total snapshots
cursor.execute("SELECT COUNT(*) FROM snapshots;")
total_snapshots = cursor.fetchone()[0]
print(f"Total snapshots taken: {total_snapshots}")

# Close the connection
conn.close()