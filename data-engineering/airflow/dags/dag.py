from datetime import datetime, timedelta
import json
import sys
from airflow import DAG
from airflow.operators.python import PythonOperator

# import your project functions
from scraper.property24scraper import scrape_property24
from scraper.kenya_property_center import scrape_kenya_property_center
from database.transform import clean_listings
from database.insert_data import insert_many_listings
from database.export_data import export_to_csv
# Default DAG arguments
default_args = {
    "owner": "warren",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

RAW_PATH_P24 = "/tmp/listings_raw_property24.json"
RAW_PATH_KPC = "/tmp/listings_raw_kenya_property_center.json"
RAW_PATH = "/tmp/listings_raw.json"
CLEANED_PATH = "/tmp/listings_cleaned.json"

# Scrape property24 task
def scrape_property24_task(ti):
    listings = scrape_property24()

    if not listings:
        raise ValueError("No listings scraped from Property24")
    
    with open(RAW_PATH_P24, "w") as f:
        json.dump(listings, f)
    
    # return instead of xcom push
    print(f"Scraped {len(listings)} listings from Property24 and saved to {RAW_PATH_P24}")

# Scrape kenya property center task
def scrape_kenya_property_center_task(ti):
    listings = scrape_kenya_property_center()

    if not listings:
        raise ValueError("No listings scraped from Kenya Property Center")

    with open(RAW_PATH_KPC, "w") as f:
        json.dump(listings, f)

    print(f"Scraped {len(listings)} listings from Kenya Property Center and saved to {RAW_PATH_KPC}")

# merge task
def merge_task(ti):
    with open(RAW_PATH_P24) as f:
        p24_listings = json.load(f)

    with open(RAW_PATH_KPC) as f:
        kpc_listings = json.load(f)

    all_listings = p24_listings + kpc_listings

    with open(RAW_PATH, "w") as f:
        json.dump(all_listings, f)

    print(f"Merged {len(p24_listings)} Property24 listings and {len(kpc_listings)} Kenya Property Center listings into {len(all_listings)} total listings. Saved to {RAW_PATH}")

# Transform task
def transform_task(ti):
    with open(RAW_PATH) as f:
        raw_listings = json.load(f)
    
    cleaned = clean_listings(raw_listings)

    with open(CLEANED_PATH, "w") as f:
        json.dump(cleaned, f)
    
    # return instead of xcom_push
    print(f"Transformed {len(cleaned)} listings. Saved to {CLEANED_PATH}")

# load task
def load_task(ti):
    with open(CLEANED_PATH) as f:
        listings = json.load(f)

    if not listings:
        raise ValueError("No cleaned listings to insert")

    insert_many_listings(listings)

# export task
def export_task(ti):
    export_to_csv()


# DAG defination
with DAG(
    dag_id="smart_real_estate_pipeline",
    default_args=default_args,
    description="Scrape Property24, transform, and load into PostgreSQL",
    schedule="@daily",
    start_date=datetime(2026, 7, 1),
    catchup=False,
    max_active_runs=1,
    tags=["real_estate", "scraping", "postgres"],
) as dag:

    scrape_property24_op = PythonOperator(
        task_id="scrape_property24",
        python_callable=scrape_property24_task,
    )

    scrape_kenya_property_center_op = PythonOperator(
    task_id="scrape_kenya_property_center",
    python_callable=scrape_kenya_property_center_task,
    )

    merge_listings_op = PythonOperator(
        task_id="merge_listings",
        python_callable=merge_task,
    )

    transform_listings_op = PythonOperator(
        task_id="transform_listings",
        python_callable=transform_task,
    )

    load_listings_op = PythonOperator(
        task_id="load_listings",
        python_callable=load_task,
    )
    export_listings_op = PythonOperator(
        task_id = "export_listings",
        python_callable=export_task,
    )

    # pipeline order
    (scrape_property24_op, scrape_kenya_property_center_op) >> merge_listings_op >> transform_listings_op >> load_listings_op >> export_listings_op
    
    