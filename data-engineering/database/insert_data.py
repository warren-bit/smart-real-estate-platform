from datetime import datetime
from zoneinfo import ZoneInfo
from psycopg2.extras import execute_values
from database.connection import get_db_connection

# (table column, key in the listing dict)
FIELDS = [
    ("source",            "source"),
    ("source_listing_id", "source_listing_id"),
    ("title",             "title"),
    ("price_raw",         "price_raw"),
    ("region",            "region"),
    ("location",          "location"),
    ("constituency",      "constituency"),
    ("address",           "address"),
    ("bedrooms",          "bedrooms"),
    ("bathrooms",         "bathrooms"),
    ("floor_size_raw",    "floor_size_raw"),
    ("excerpt",           "excerpt"),
    ("link",              "link"),
    ("content_hash",      "content_hash"),
]
DB_COLS = [col for col, _ in FIELDS]


def insert_many_listings(listings, page_size=1000):
    print(sorted(listings[0].keys()))
    """Replace today's rows for each source in `listings`, in one transaction."""
    now = datetime.now(ZoneInfo("Africa/Nairobi"))
    scrape_date = now.date()

    by_source = {}
    for item in listings:
        by_source.setdefault(item["source"], []).append(item)

    conn = get_db_connection()
    try:
        with conn, conn.cursor() as cur:             # commits on success, rolls back on error
            for source, items in by_source.items():
                cur.execute(
                    "DELETE FROM raw.raw_listings WHERE scrape_date = %s AND source = %s",
                    (scrape_date, source))
                rows = [
                    tuple(item[key] for _, key in FIELDS) + (scrape_date, now)
                    for item in items
                ]
                execute_values(
                    cur,
                    f"INSERT INTO raw.raw_listings ({', '.join(DB_COLS)}, scrape_date, scraped_at) VALUES %s",
                    rows,
                    page_size=page_size)
            print(f"Loaded {sum(len(v) for v in by_source.values())} rows for {scrape_date}")
    finally:
        conn.close()