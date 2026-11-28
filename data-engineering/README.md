# Kenya Property Market Warehouse

A data engineering pipeline that turns scraped Kenyan property listings into a dimensional (star schema) warehouse, so market questions such as "what is the median asking price per square metre by region and property type, by month?" can be answered with plain SQL and a full price history.

Scrapers and orchestration run in Apache Airflow, raw data lands in Supabase PostgreSQL, and a Databricks lakehouse (bronze, silver, gold) builds the analytics model. This is the data engineering component of the **Smart Real Estate Analytics Platform**. Built by Warren Otieno.

## Contents

1. [Architecture](#architecture)
2. [Quick start](#quick-start)
3. [Scope and sources](#scope-and-sources)
4. [Layers](#layers)
5. [Data model](#data-model)
6. [Design decisions](#design-decisions)
7. [Data quality](#data-quality)
8. [Business questions](#business-questions)
9. [Running the pipeline](#running-the-pipeline)
10. [Operational notes](#operational-notes)
11. [Known limitations](#known-limitations)
12. [Example queries](#example-queries)
13. [Repository structure](#repository-structure)
14. [Status and roadmap](#status-and-roadmap)
15. [Contributing](#contributing)

## Architecture

![image_1795861681903.png](./image_1795861681903.png "image_1795861681903.png")

The Airflow DAG `smart_real_estate_pipeline` runs daily:

![image_1795861474284.png](./image_1795861474284.png "image_1795861474284.png")

| Component | Technology |
|---|---|
| Scraping | Python, Requests, BeautifulSoup |
| Orchestration of scraping and raw data load | Apache Airflow in Docker |
| Raw data landing zone | Supabase PostgreSQL |
| Data Lakehouse (bronze, silver, gold) | Databricks, Unity Catalog, Delta tables, catalog `smart_real_estate` |
| Orchestration of the lakehouse | Databricks job with five dependent tasks |

## Quick start

### Prerequisites

- Python 3.10 or newer
- Docker and Docker Compose
- Git
- A Supabase PostgreSQL project (the raw landing zone)
- A Databricks workspace with Unity Catalog (for bronze, silver and gold)

### Setup

```bash
# Clone the repository and enter the project folder
git clone <your-repository-url>
cd <repository>/data-engineering

# Create and activate a virtual environment
python3 -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt

# Create your environment file and fill in your own credentials
cp .env.example .env
```

### Environment variables

```
SUPABASE_DB=postgres
SUPABASE_USER=postgres.your_project_ref
SUPABASE_PASSWORD=your_password
SUPABASE_HOST=db.your_project_ref.supabase.co
SUPABASE_PORT=5432
```

Never commit real credentials. Keep every `.env` file out of version control and share only the `.env.example` template.

### Run a small test

This scrapes a few pages per region from each site and prints a sample row, without loading anything:

```bash
python3 tests/test_pipeline.py
```

### Run the pipeline with Airflow

```bash
cd airflow

# Run the containers as your own user so mounted folders stay writable
echo "AIRFLOW_UID=$(id -u)" >> .env

docker compose up -d

# Trigger a run manually (otherwise it runs daily)
docker compose exec airflow-scheduler airflow dags trigger smart_real_estate_pipeline
```

The raw tables must exist before the first run.

## Scope and sources

### Geographic coverage

Both sources are limited to the same six regions, so their data can be compared fairly:

| Region | County |
|---|---|
| nairobi | Nairobi |
| thika | Kiambu |
| juja | Kiambu |
| ruiru | Kiambu |
| kikuyu | Kiambu |
| kitengela | Kajiado |

Future expansion: the rest of Kiambu County, Machakos, Kajiado and Rongai.

### Sources

| Source | Status | Notes |
|---|---|---|
| Property24 Kenya | Live | Searched by region code |
| Kenya Property Centre | Live | Added after Property24; URLs have the form `/for-sale/{county}/{town}`, with Nairobi at county level |
| BuyRentKenya | Not scheduled | The scraper module is kept in the repository but is not part of the DAG |

### How scraping behaves

- Each region is paginated until a page returns no new links, with a ceiling of 200 pages, so coverage follows the real size of the results instead of a fixed page count.
- There is a 2-second delay between page requests.
- If page 1 of a region returns no listings, the run fails loudly, because that usually means the site layout changed.
- Duplicate links are dropped within a run. Some sites pin the same promoted listings to the top of every page.
- Every listing keeps the `region` it was found under.

## Layers

| Layer | Location | Contents | How it is loaded |
|---|---|---|---|
| Raw | Supabase `raw.raw_listings` | Listings as scraped, plus `scrape_date`, `scraped_at`, `region`, `source_listing_id`, `content_hash` | Airflow replaces the rows of the current `scrape_date` for each source, in one transaction |
| Bronze | `smart_real_estate.bronze.raw_listings` | A copy of raw | Databricks managed ingestion pipeline `lakehouse_to_bronze` (primary key `raw_id`) |
| Silver | `smart_real_estate.silver.listings` | One cleaned, typed row per listing per day | Rebuilt in full from bronze on each run |
| Gold | `smart_real_estate.gold.*` | Star schema: one fact table and four dimensions | `MERGE` from silver |

### Raw table columns

`raw_id` (generated), `source`, `source_listing_id`, `title`, `price_raw`, `region`, `location`, `constituency`, `address`, `bedrooms`, `bathrooms`, `floor_size_raw`, `excerpt`, `link`, `content_hash`, `scrape_date`, `scraped_at`.

Values are kept as the text that was scraped (including the literal `N/A`). Parsing and cleaning happen in silver, so the original value is always available.

## Data model

![data_model_erd_1795862188477.png](./data_model_erd_1795862188477.png "data_model_erd_1795862188477.png")

### Grain

| Table | One row represents |
|---|---|
| `listing_snapshot_fact` | One listing, observed on one scrape date |
| `listing_dim` | One listing on one site (`source_id` + `source_listing_id`) |
| `location_dim` | One area-level location (region + constituency + area) |
| `date_dim` | One calendar day |
| `source_dim` | One scraped website |

## Design decisions

**Price is a measure in the fact table, not an attribute of the listing.** Prices change between scrapes, so each day's price is its own fact row. That keeps the full price history and lets price cuts be computed by comparing consecutive snapshots.

**Surrogate keys are deterministic hashes, not row numbers.** Keys are `abs(xxhash64(...))` of the natural key (listing: `source_id` + `source_listing_id`; location: region, constituency and area joined into one string with NULLs replaced by empty text; snapshot: `listing_id` + `date_id`). A sequence or `ROW_NUMBER()` restarts on each run and would hand the same id to different rows. Hashes give the same key for the same row on every run, which also makes a full rebuild safe. NULLs are replaced before hashing because hash functions ignore NULLs, so `('a', NULL, 'b')` and `('a', 'b', NULL)` would otherwise collide.

**The natural key is `(source_id, source_listing_id)`.** A site's listing ID is only unique within that site, so the source is part of the key. IDs are stored as text because they are identifiers, not quantities. Each site's ID is read from its listing URL.

**`content_hash` detects change; it never identifies a listing.** Identical units in one development can share the same content under different IDs. The raw table therefore has no unique constraint on the hash, because an unchanged listing legitimately appears again every day.

**The raw load is idempotent.** For each source, the load deletes that day's rows and inserts the new ones in a single transaction, so a rerun replaces the day instead of adding to it, and a failed insert rolls the delete back. Only sources that returned rows are touched, so a failed scraper never wipes its day.

**`scrape_date` is the Nairobi calendar date of the load step**, not Airflow's logical run date. The logical date can be the previous day for a midnight run and would mislabel a late retry or a manual run.

**Constraints are informational, so loads enforce uniqueness.** Unity Catalog primary and foreign keys document the relationships but are not enforced. Uniqueness comes from `MERGE` on the keys above and from the quality checks in the job.

**Silver keeps one row per `(source, source_listing_id, scrape_date)`.** If a day was loaded twice, the row with the highest `raw_id` wins.

**Silver defines the scope.** Raw and bronze keep everything that was scraped. Silver keeps only the six regions in scope, so widening or narrowing the scope is a change to one view, followed by a rebuild.

**Bad values are flagged, not deleted.** `price_flag`, `floor_size_flag` and `county_source` record why a value is NULL or how it was derived, and the original text is kept next to the parsed value.

**County comes from the constituency first, and from the search region only as a fallback.** `region` is the search page a listing was found on, which is a hint and not a place. `county_source` shows which one was used.

**`listing_dim` is Type 1** (current attributes only). History lives in the fact table. SCD Type 2 is on the roadmap.

## Data quality

### Parsing rules in silver

| Field | Rule |
|---|---|
| `price_kes` | Digits extracted from the text; values under KSh 500,000 are set to NULL and flagged `outlier`; unparseable text is flagged `invalid`; `N/A` is flagged `missing` |
| `bedrooms`, `bathrooms` | Digits extracted from values such as `3`, `1 bed` or `4.5 baths` |
| `floor_size_sqm` | Digits extracted from values such as `42 m²` or `1,200 sqm`; values outside 10 to 2,000 m² are set to NULL and flagged `outlier`; a floor size below 15 m² per bedroom is set to NULL and flagged `suspect` |
| `price_per_sqm` | Calculated only when both a price and a valid floor size exist |
| `property_type` | Keyword match on the title (apartment, townhouse, house, land, commercial), with an explicit `other` bucket to measure what the lookup misses |
| `listing_type` | Read from the listing URL (`-for-sale-in-` means sale) |
| `region` scope | Only the six regions in [scope](#geographic-coverage) are kept; Kenya Property Centre rows are scoped by the town in their address |

### Source-specific handling

- **Property24:** the location field gives the area; the address begins with a plus code.
- **Kenya Property Centre:** addresses look like `Neighbourhood, Town, County`. Some are `Neighbourhood, County` with no town, and those are outside the town-based scope. Development listings state a "prices start from" figure, so their price is a starting price and not the price of a specific unit.

### Automated checks

The Databricks job ends with a `quality_checks` task that fails the job if any of these `assert_true` checks is false:

- the number of fact rows equals the number of silver rows
- no duplicate `listing_id` in `listing_dim`
- no duplicate `location_id` in `location_dim`
- no duplicate `(listing_id, date_id)` in the fact table
- the latest scrape date is yesterday or today, so a stopped scraper fails the job instead of silently reprocessing old data

## Business questions

`databricks/business_questions.ipynb` holds the queries. The model supports questions such as:

**Prices and value**
- What is the median asking price and price per m² by county, region and property type?
- Which areas are cheapest and most expensive per m² for a 3-bedroom apartment?
- What can a given budget buy in each area?
- Which listings are priced far below their area's median per m²?

**Supply**
- Where is the stock concentrated, and what is the bedroom and property-type mix by area?

**Sources**
- Do Property24 and Kenya Property Centre price the same areas differently?

**Data coverage**
- What share of listings have a floor size, and so a price per m²?

**With history** (these improve with every day of snapshots)
- Price trends by area, week over week
- Price cuts: which listings dropped their price, and by how much
- New listings per day and listings that stop appearing

## Running the pipeline

### One-time setup

1. In Supabase, create the schema `raw` and the table `raw.raw_listings` (see [Raw table columns](#raw-table-columns); `raw_id` is generated, and `content_hash` must not have a unique constraint).
2. In Databricks, create the schemas `bronze`, `silver` and `gold` in the catalog `smart_real_estate`.
3. Create the managed ingestion pipeline `lakehouse_to_bronze` from `raw.raw_listings` (primary key `raw_id`).
4. Create the reference tables `silver.ref_constituency_county` and `silver.ref_region_county`.
5. Create the silver views `v1_dedup`, `v2_numbers` and `v3_clean`.
6. Create the gold tables.

The notebooks in `databricks/` cover these steps:

| Notebook | Purpose |
|---|---|
| `gold_layer_data_modeling.ipynb` | Gold table definitions |
| `silver_layer_transformation.ipynb` | Silver views and the silver table |
| `silver_to_gold_migration.ipynb` | Dimension and fact merges |
| `quality_checks.ipynb` | The automated checks |
| `business_questions.ipynb` | Analysis queries |

Do not put the reference-table creation in the daily job: it uses `CREATE OR REPLACE` and would erase the constituencies added since.

### Daily flow

1. **Airflow** scrapes both sites, merges, transforms and loads into raw, then writes a CSV export to `airflow/exports/`.
2. The **Databricks job** runs these tasks in order:

| Task | What it does |
|---|---|
| `ingest_bronze` | Runs the `lakehouse_to_bronze` ingestion pipeline |
| `build_silver` | Rebuilds `silver.listings` |
| `gold_dimensions` | Merges `source_dim`, `date_dim`, `location_dim` and `listing_dim` |
| `gold_fact` | Merges `listing_snapshot_fact` |
| `quality_checks` | Runs the assertions above |

Every step can be repeated safely. The job does not depend on the date it runs, so a failed run can simply be rerun.

The Databricks job can run on its own schedule, or be triggered at the end of the DAG with `DatabricksRunNowOperator` (planned).

## Operational notes

**A partial test scrape followed by a full scrape on the same day.** The raw load replaces a day's rows, and silver is rebuilt from bronze, so both follow the latest scrape. The fact table only inserts and updates through `MERGE`, so it never removes a row. If some test listings are no longer on the site after the full scrape, their fact rows remain, and the `fact rows = silver rows` check fails. Nothing is wrong with the pipeline; the extra rows are leftovers from the test.

- If the check passes after the full run, do nothing.
- If it fails, delete only that day's fact rows and rerun the `gold_fact` and `quality_checks` tasks. Use the day's `date_id` in `YYYYMMDD` form:

```sql
DELETE FROM smart_real_estate.gold.listing_snapshot_fact WHERE date_id = 20261119;
```

Earlier days keep their history.

**Changing the cleaning logic or the scope.** The silver views are created once. If you change their definitions, rerun the `CREATE OR REPLACE VIEW` statements, then the job.

**Rebuilding gold after the scope changes.** The merges never delete, so rows that fall out of scope stay in gold. Because silver is rebuilt in full and holds every day, gold can be regenerated: delete the fact and listing dimension rows, run the job, then remove the locations nothing uses any more.

```sql
DELETE FROM smart_real_estate.gold.listing_snapshot_fact;
DELETE FROM smart_real_estate.gold.listing_dim;
-- run the Databricks job, then:
DELETE FROM smart_real_estate.gold.location_dim
WHERE location_id <> -1
  AND location_id NOT IN (SELECT location_id FROM smart_real_estate.gold.listing_snapshot_fact);
```

**The scraper must run every day.** A missed day is a gap in the price history that cannot be filled later, because a scraper can only observe the site as it is now. The freshness check fails the job when this happens. If a gap occurs, leave it empty and document it; never copy a previous day forward.

**File permissions in Docker.** If Airflow cannot write to `exports/` or you cannot save files in `airflow/`, the containers are running as a different user from the folder's owner. Set `AIRFLOW_UID` to your own user id (see [Quick start](#run-the-pipeline-with-airflow)) and restart the containers.

## Known limitations

- **Two sources.** The model is source-agnostic, but cross-site matching of the same property is not built, so a development listed on both sites counts twice.
- **Floor size is often missing**, and never present for land, so `price_per_sqm` is available for only part of the data. Measure the share with the coverage query below.
- **Development listings use "from" prices** (mostly Kenya Property Centre), which can distort price per m².
- **No listing publication date.** `days_since_first_seen` counts days since this pipeline first saw a listing, not how long it has been on the market.
- **No amenities or agents.** Listing pages show only a short excerpt. These need a scrape of each detail page.
- **County is partly derived.** Rows where `county_source` is `region` rest on the search area, and the constituency list needs to be checked against the official IEBC wards.
- **Kenya Property Centre addresses are not yet split into area and constituency.** The neighbourhood is in the address text, and a neighbourhood-to-constituency lookup still has to be built.
- **Addresses with no town** (for example `Membley Estate, Kiambu`) are excluded for Kenya Property Centre, even when the neighbourhood belongs to a town in scope.
- **Delistings are not tracked.** A listing that disappears simply stops appearing in later snapshots.
- **History starts on 18 November 2026.** The first two days (18 and 19 November) are small test loads, so the first full snapshot is 20 November. There are no snapshots for 21 to 23 November because the scraper was not running.
- **Scope changes affect comparability.** Earlier data was filtered to the current six regions, so anything outside them (such as Kiambu Town) is not in the warehouse.

## Example queries

Median price per square metre, sales only, by county and property type:

```sql
SELECT loc.county, ld.property_type, d.year, d.month,
       percentile_approx(f.price_per_sqm, 0.5) AS median_price_per_sqm,
       COUNT(*) AS listings
FROM smart_real_estate.gold.listing_snapshot_fact f
JOIN smart_real_estate.gold.location_dim loc ON f.location_id = loc.location_id
JOIN smart_real_estate.gold.listing_dim  ld  ON f.listing_id  = ld.listing_id
JOIN smart_real_estate.gold.date_dim     d   ON f.date_id     = d.date_id
WHERE f.price_per_sqm IS NOT NULL
  AND ld.listing_type = 'sale'
GROUP BY 1, 2, 3, 4
ORDER BY 1, 2, 3, 4;
```

Share of listings that have a price per square metre, by county:

```sql
SELECT loc.county,
       COUNT(*)                AS snapshots,
       COUNT(f.price_per_sqm)  AS with_price_per_sqm,
       ROUND(100.0 * COUNT(f.price_per_sqm) / COUNT(*), 1) AS pct_with_price_per_sqm
FROM smart_real_estate.gold.listing_snapshot_fact f
JOIN smart_real_estate.gold.location_dim loc ON f.location_id = loc.location_id
GROUP BY 1
ORDER BY 2 DESC;
```

Price cuts between consecutive snapshots (works across gaps in scraping):

```sql
WITH s AS (
  SELECT f.listing_id, d.full_date, f.price_kes,
         LAG(f.price_kes) OVER (PARTITION BY f.listing_id ORDER BY d.full_date) AS prev_price
  FROM smart_real_estate.gold.listing_snapshot_fact f
  JOIN smart_real_estate.gold.date_dim d ON f.date_id = d.date_id
  WHERE f.price_kes IS NOT NULL
)
SELECT listing_id, full_date, prev_price, price_kes,
       ROUND(100.0 * (price_kes - prev_price) / prev_price, 1) AS pct_change
FROM s
WHERE prev_price IS NOT NULL AND price_kes < prev_price;
```

## Repository structure

```text
data-engineering/
├── README.md
├── requirements.txt
├── content_hash.py                 # content hash used for change detection
├── airflow/
│   ├── dags/dag.py                 # smart_real_estate_pipeline
│   ├── docker-compose.yaml
│   ├── init-db/                    # Airflow metadata database setup
│   ├── exports/                    # daily CSV exports (not for version control)
│   ├── logs/                       # Airflow logs (not for version control)
│   ├── config/
│   └── plugins/
├── scraper/
│   ├── property24scraper.py
│   ├── kenya_property_center.py
│   ├── buyrentkenya.py             # not scheduled
│   └── schema_normalizer.py        # unified schema across sources
├── database/
│   ├── connection.py
│   ├── create_tables.py
│   ├── transform.py                # cleaning, IDs and content hash
│   ├── location_normalizer.py
│   ├── insert_data.py              # source-scoped, idempotent raw load
│   └── export_data.py
├── databricks/                     # lakehouse notebooks
│   ├── gold_layer_data_modeling.ipynb
│   ├── silver_layer_transformation.ipynb
│   ├── silver_to_gold_migration.ipynb
│   ├── quality_checks.ipynb
│   └── business_questions.ipynb
├── docs/
│   ├── data_dictionary.md
│   └── images/
├── notebooks/EDA.ipynb
└── tests/test_pipeline.py
```

## Status and roadmap

- [x] Property24 scraper and raw load
- [x] Kenya Property Centre as a second source
- [x] Bronze ingestion pipeline
- [x] Silver cleaning, deduplication and region scope
- [x] Gold star schema and loads
- [x] Databricks job with quality checks, including a freshness check
- [ ] Airflow triggers the Databricks job at the end of the DAG
- [ ] Split Kenya Property Centre addresses into area and constituency, with a neighbourhood lookup
- [ ] Several weeks of history collected and price-change analysis
- [ ] Run the scrape on a hosted scheduler so no days are missed
- [ ] Dashboard on the gold layer
- [ ] SCD Type 2 on `listing_dim` using `content_hash`
- [ ] Cross-site matching of the same property
- [ ] Detail-page scrape for amenities and agents
- [ ] Delisting detection

## Contributing

Use short-lived branches off `main` and open a pull request to merge back. Do not push directly to `main`.

```
feat/     new features         e.g. feat/new-source-scraper
fix/      bug fixes            e.g. fix/dag-start-date
database/ schema or DB changes e.g. database/schema-transform
infra/    infrastructure       e.g. infra/airflow-docker
chore/    housekeeping         e.g. chore/update-gitignore
```

The CSV exports are not committed because of their size. Keep `airflow/exports/` and `airflow/logs/` in `.gitignore`.