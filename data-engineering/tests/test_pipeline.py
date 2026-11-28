import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scraper.property24scraper import scrape_property24
from scraper.kenya_property_center import scrape_kenya_property_center
from database.transform import clean_listings
from database.insert_data import insert_many_listings

# Step 1 - Scrape property24
print("Scraping Property24...")
raw_listings = scrape_property24(max_pages=1)
print(f"Scraped {len(raw_listings)} listings")
print("Sample raw:", raw_listings[0])

# Step 2 - Scrape Kenya Property Center
print("Scraping Kenya Property Center...")
raw_listings = scrape_kenya_property_center(max_pages=1)
print(f"Scraped {len(raw_listings)} listings")
print("Sample raw:", raw_listings[0])

# combined_listings = raw_listings + brk_listings
# print(f"Total combined listings: {len(combined_listings)}")

# Step 2 - Transform
# print("\nTransforming...")
# cleaned = clean_listings(raw_listings)
# print(f"Cleaned {len(cleaned)} listings")
# print("Sample cleaned:", cleaned[0])

# Step 3 - Load
# print("\nLoading into PostgreSQL...")
# insert_many_listings(cleaned)