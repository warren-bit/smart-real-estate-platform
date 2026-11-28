from bs4 import BeautifulSoup
import requests
import time
from urllib.parse import urljoin
from scraper.schema_normalizer import normalize_schema

base_url = "https://www.property24.co.ke/property-for-sale-in-{region}-c{region_code}?page={page_number}"

headers = {
    "User-Agent": "Mozilla/5.0"
}

session = requests.Session()
session.headers.update(headers)

regions = {
    'nairobi': 1890,
    'thika': 1850,
    'kikuyu': 1847,
    'juja': 1846,
    'ruiru': 1849,
    'kitengela': 1871
}

def get_page(url):
    try:
        r = session.get(url, timeout=30)
    except requests.RequestException as e:
        print(f"Request failed: {url}: {e}")
        return None
    if r.status_code != 200:
        print(f"Failed to retrieve page: {url}. Status code: {r.status_code}")
        return None
    return r.text

def safe_get_text(element, default='N/A'):
    if element is None:
        return default
    return element.get_text(strip=True) or default

def scrape_property24(max_pages=200):
    all_listings = []

    for region_name, region_code in regions.items():
        print(f"\nScraping region: {region_name} (c{region_code})")
        seen = set()                                    # links already collected for this region

        for page_number in range(1, max_pages + 1):
            url = base_url.format(
                region=region_name,
                region_code=region_code,
                page_number=page_number)
            page_content = get_page(url)

            if page_content is None:
                if page_number == 1:
                    raise RuntimeError(f"Could not load page 1 for {region_name}")
                break                                   # failed, or past the last page

            soup = BeautifulSoup(page_content, 'html.parser')
            listings = soup.find_all('div', class_='p24_regularTile')

            if page_number == 1 and not listings:
                raise RuntimeError(
                    f"0 listings on page 1 for {region_name}: the site layout probably changed")

            new = 0
            for listing in listings:
                a_tag = listing.find('a')
                href = a_tag['href'] if a_tag and a_tag.get('href') else None
                full_url = urljoin("https://www.property24.co.ke", href) if href else 'N/A'

                if full_url in seen:
                    continue
                seen.add(full_url)
                new += 1

                listing_data = {
                    'source': 'property24',
                    'title': safe_get_text(listing.find('span', class_='p24_propertyTitle')),
                    'price': safe_get_text(listing.find('span', class_='p24_price')),
                    'region': region_name,
                    'location': safe_get_text(listing.find('span', class_='p24_location')),
                    'address': safe_get_text(listing.find('span', class_='p24_address')),
                    'bedrooms': safe_get_text(listing.find('span', title='Bedrooms')),
                    'bathrooms': safe_get_text(listing.find('span', title='Bathrooms')),
                    'floor_size': safe_get_text(listing.find('span', title='Floor Size')),
                    'excerpt': safe_get_text(listing.find('span', class_='p24_excerpt')),
                    'link': full_url
                }
                all_listings.append(normalize_schema(listing_data))

            print(f"Page {page_number}: {len(listings)} listings, {new} new")
            if new == 0:                                # no new links: the results have ended
                break
            time.sleep(2)

    return all_listings
