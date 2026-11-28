from bs4 import BeautifulSoup
import requests
import time
from urllib.parse import urljoin

base_url = "https://kenyapropertycentre.com/for-sale/{path}?page={page}"
headers = {
    "User-Agent": "Mozilla/5.0"
}

session = requests.Session()
session.headers.update(headers)

regions = [
    ('nairobi', ''),
    ('kiambu', 'thika'),
    ('kiambu', 'juja'),
    ('kiambu', 'ruiru'),
    ('kiambu', 'kikuyu'),
    ('kajiado', 'kitengela'),
]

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

def safe_get_text(el, default="N/A"):
    if el is None:
        return default
    return el.get_text(strip=True) or default

def house_features(listing):
    features = listing.find_all('span', class_='inline-flex items-center gap-1.5')
    bedrooms = 'N/A'
    bathrooms = 'N/A'
    floor_size = 'N/A'

    for feature in features:
        text = safe_get_text(feature).lower()

        if 'bed' in text:
            bedrooms = text
        elif 'bath' in text:
            bathrooms = text
        elif 'sqm' in text:
            floor_size = text
    return bedrooms, bathrooms, floor_size

def scrape_kenya_property_center(max_pages=200):
    all_listings = []
    seen = set()

    for county_name, region_name in regions:
        region_label = region_name or county_name
        print(f"\nScraping region: {region_label}")

        for page_number in range(1, max_pages + 1):
            path = f"{county_name}/{region_name}" if region_name else county_name
            url = base_url.format(path=path, page=page_number)
            page_content = get_page(url)
            if page_content is None:
                break                                   # failed or past the last page

            soup = BeautifulSoup(page_content, 'html.parser')
            listings = soup.find_all(
                'article',
                class_='group relative block overflow-hidden rounded-xl bg-card shadow-sm flex flex-col md:flex-row')

            if page_number == 1 and not listings:
                raise RuntimeError("0 listings on page 1: the site layout probably changed")

            new = 0
            for listing in listings:
                bedrooms, bathrooms, floor_size = house_features(listing)
                a_tag = listing.find('a')
                href = a_tag['href'] if a_tag and a_tag.get('href') else None
                full_url = urljoin("https://kenyapropertycentre.com/", href) if href else 'N/A'

                if full_url in seen:
                    continue
                seen.add(full_url)
                new += 1

                all_listings.append({
                    'source': 'kenya_property_center',
                    'title': safe_get_text(listing.find('h3', class_='mt-1.5 line-clamp-2 text-xl font-semibold text-foreground-strong')),
                    'price': safe_get_text(listing.find('div', class_='flex items-baseline gap-1.5')),
                    'region': region_label,
                    'address': safe_get_text(listing.find('span', class_='inline-flex min-w-0 items-center gap-1')),
                    'location': safe_get_text(listing.find('span', class_='inline-flex min-w-0 items-center gap-1')),
                    'bedrooms': bedrooms,
                    'bathrooms': bathrooms,
                    'floor_size': floor_size,
                    'excerpt': safe_get_text(listing.find('p', class_='mt-1 line-clamp-2 text-[0.8125rem] text-foreground-muted')),
                    'link': full_url,
                })

            print(f"Page {page_number}: {len(listings)} listings, {new} new")
            if new == 0:                                # no new links: the results have ended
                break
            time.sleep(2)

    return all_listings

