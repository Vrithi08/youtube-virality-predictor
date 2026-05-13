import sqlite3

conn = sqlite3.connect("data/raw/videos.db")

total = conn.execute("SELECT COUNT(*) FROM videos").fetchone()[0]
trending = conn.execute("SELECT COUNT(*) FROM videos WHERE is_trending=1").fetchone()[0]
non_trending = conn.execute("SELECT COUNT(*) FROM videos WHERE is_trending=0").fetchone()[0]

print(f"Total videos: {total}")
print(f"Trending: {trending}")
print(f"Non-trending: {non_trending}")

conn.close()