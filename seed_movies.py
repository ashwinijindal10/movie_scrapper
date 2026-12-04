import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup
from urllib3.util import Retry
from requests.adapters import HTTPAdapter

# Configuration holding defaults and thread setups
class ScraperConfig:
    def __init__(self, url_template, start_page=1, limit=0, max_pages=0, delay=1.0, max_workers=5):
        # Automatically clean up and build the {page}.html template from the user's input URL
        cleaned_url = re.sub(r"/(default/)?\d+\.html$", "", url_template).rstrip("/")
        self.url_template = cleaned_url + "/default/{page}.html"
        self.start_page = start_page
        self.limit = limit
        self.max_pages = max_pages
        self.delay = delay
        self.max_workers = max_workers
        self.user_agent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"

def get_robust_session(config):
    """Creates a request Session configured with connection pooling and automated retries."""
    session = requests.Session()
    session.headers.update({"User-Agent": config.user_agent})

    # Automatically retry on failed DNS lookups, connection failures, or common transient status codes
    retries = Retry(
        total=3,
        backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504],
        raise_on_status=False
    )

    # Increase connection pool sizes to support concurrent threads safely
    adapter = HTTPAdapter(pool_connections=config.max_workers * 2, pool_maxsize=config.max_workers * 2, max_retries=retries)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session

def fetch_download_servers(session, source_url):
    """Visits the source server page and extracts all links matching 'Start Download Now'."""
    try: 
        response = session.get(source_url, timeout=12)
        if response.status_code != 200:
            return []
        soup = BeautifulSoup(response.text, "html.parser")
        servers = []

        for link in soup.find_all("a"):
            link_text = link.get_text(" ", strip=True)
            link_title = link.get("title", "")

            if "start download now" in link_text.lower() or "start download now" in link_title.lower():
                href = link.get("href")
                if href:
                    servers.append(urljoin(source_url, href))
        return servers
    except Exception as e:
        print(f"  [!] Error fetching download servers from {source_url}: {e}")
        return []

def extract_movie_details(session, movie_url, config):
    """Visits the movie page to extract category, genres, and detailed download locations with server links."""
    try:
        # Respectful dynamic delay per worker thread
        if config.delay > 0:
            time.sleep(config.delay)

        response = session.get(movie_url, timeout=12)
        if response.status_code != 200:
            return "Unknown", "", []
        soup = BeautifulSoup(response.text, "html.parser")

        # Extract Category from breadcrumb navigation links (often preceding the movie title)
        category = "Unknown"
        path_links = soup.select("div.path a")
        if len(path_links) >= 2:
            # Usually breadcrumbs have Home > Category > Subcategory > Movie Name
            category = path_links[-1].get_text(strip=True)
        elif path_links:
            category = path_links[0].get_text(strip=True)

        # Extract Genres
        genres = ""
        text_content = soup.get_text(" ")
        genres_match = re.search(r"Genres\s*:\s*(.*?)(?=\s+\w+\s*:|$)", text_content, flags=re.IGNORECASE)
        if genres_match:
            genres = genres_match.group(1).strip()

        loc_list = []
        heads = soup.select("div.head")
        for head in heads:
            head_text = head.get_text(strip=True)
            if "Download" in head_text:
                sibling = head.find_next_sibling()
                while sibling and sibling.name == "div" and "touch" in sibling.get("class", []):
                    link_tag = sibling.find("a")
                    if link_tag and link_tag.get("href"):
                        source_url = urljoin(movie_url, link_tag["href"])
                        label = link_tag.get_text(strip=True)

                        res_match = re.search(r"\b(\d{3,4}p)\b", label, flags=re.IGNORECASE)
                        res_type = res_match.group(1) if res_match else label

                        servers = fetch_download_servers(session, source_url)
                        loc_list.append({
                            "type": res_type,
                            "source": source_url,
                            "servers": servers
                        })
                    sibling = sibling.find_next_sibling()
        return category, genres, loc_list
    except Exception as e:
        print(f"[!] Error parsing movie details for {movie_url}: {e}")
        return "Unknown", "", []

def parse_listing_page_movies(soup, base_url):
    """Extracts base metadata from movie listing elements."""
    movies = []
    for link in soup.select('a[href*="/movie/"], a[href*="/show/"]'):
        text = " ".join(link.stripped_strings)
        if "Starcast" not in text and "Cast" not in text:
            continue

        def field(pattern):
            match = re.search(pattern, text, flags=re.IGNORECASE)
            return match.group(1).strip() if match else ""

        href = link.get("href", "")
        movie_url = urljoin(base_url, href)

        movies.append({
            "name": re.split(r"Starcast|Cast", text, flags=re.IGNORECASE)[0].strip(),
            "url": movie_url,
            "cast": field(r"(?:Starcast|Cast)\s*:\s*(.*?)\s+Language\s*:"),
            "language": field(r"Language\s*:\s*(.*?)\s+Length\s*:"),
            "length": field(r"Length\s*:\s*(.*)"),
            "category": "Unknown",
            "genres": "",
            "loc": "[]"
        })
    return movies

def last_listed_page(soup):
    pages = [1]
    for link in soup.select("a[href]"):
        match = re.search(r"/default/(\d+)\.html", link["href"])
        if match:
            pages.append(int(match.group(1)))
    return max(pages)

def scrape_all(config):
    session = get_robust_session(config)
    first_url = config.url_template.format(page=config.start_page)
    print(f"[*] Initializing: Fetching initial index page {config.start_page} ({first_url})")

    try:
        first_response = session.get(first_url, timeout=15)
        first_response.raise_for_status()
    except Exception as e:
        print(f"[!] Failed to reach the initial catalog page: {e}")
        return

    first_soup = BeautifulSoup(first_response.text, "html.parser")
    max_available_page = last_listed_page(first_soup)
    
    # Calculate pages to scrape relative to the starting page
    if config.max_pages > 0:
        end_page = config.start_page + config.max_pages - 1
    else:
        end_page = max_available_page

    print(f"[*] Discovered available pagination. Will scrape from page {config.start_page} up to page {end_page}.")
    raw_movies_list = []
    seen_names = set()

    # Helper inline to filter duplicates
    def add_raw_items(items):
        for item in items:
            name = item["name"]
            if name and name not in seen_names:
                seen_names.add(name)
                raw_movies_list.append(item)
                if config.limit > 0 and len(raw_movies_list) >= config.limit:
                    return True
        return False

    # Parse the starting page
    add_raw_items(parse_listing_page_movies(first_soup, first_url))

    # Collect list references sequentially to respect the pagination route
    for page in range(config.start_page + 1, end_page + 1):
        if config.limit > 0 and len(raw_movies_list) >= config.limit:
            break
        try:
            time.sleep(config.delay)
            p_url = config.url_template.format(page=page)
            res = session.get(p_url, timeout=15)
            if res.status_code == 200:
                parsed_items = parse_listing_page_movies(BeautifulSoup(res.text, "html.parser"), p_url)
                if not parsed_items:
                    break
                add_raw_items(parsed_items)
        except Exception as e:
            print(f"[!] Skipping catalog page {page} due to failure: {e}")

    final_limit = config.limit if config.limit > 0 else len(raw_movies_list)
    target_movies = raw_movies_list[:final_limit]
    print(f"[*] Base metadata acquired. Now resolving deep details for {len(target_movies)} movies/shows using {config.max_workers} threads.")

    # Step 2: Use a ThreadPoolExecutor to perform concurrent operations on individual movie items
    processed_movies = []
    with ThreadPoolExecutor(max_workers=config.max_workers) as executor:
        future_to_movie = {
            executor.submit(extract_movie_details, session, m["url"], config): m
            for m in target_movies
        }

    # Keep track of sequential sequence id starting from 1
        seq_id = 1
        for index, future in enumerate(as_completed(future_to_movie), 1):
            movie_meta = future_to_movie[future]
            try:
                category_data, genres_data, loc_data = future.result()
                movie_meta["S.No."] = seq_id
                movie_meta["category"] = category_data
                movie_meta["genres"] = genres_data
                movie_meta["loc"] = json.dumps(loc_data)
                processed_movies.append(movie_meta)
                print(f"  [{index}/{len(target_movies)}] Successfully processed: {movie_meta['name']} | Category: {category_data}")
                seq_id += 1
            except Exception as exc:
                print(f"  [!] Item {movie_meta['name']} generated an exception: {exc}")
                movie_meta["S.No."] = seq_id
                processed_movies.append(movie_meta) # Save baseline metalist anyways
                seq_id += 1

    return processed_movies


def main():
    source = os.environ["SOURCE"]
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", source):
        raise SystemExit("source must be a lowercase name such as filmzilla")

    url = os.environ["SEED_URL"].strip()
    parts = urlsplit(url)
    if parts.scheme not in {"http", "https"} or not parts.hostname or parts.username or parts.password:
        raise SystemExit("seed_url must be an HTTP(S) URL without credentials")

    start_page, max_pages, limit = (
        int(os.environ[key]) for key in ("START_PAGE", "MAX_PAGES", "MOVIE_LIMIT")
    )
    if start_page < 1 or min(max_pages, limit) < 0:
        raise SystemExit("start_page must be positive and max_pages and limit must be nonnegative")

    output_dir = Path(os.environ["RUNNER_TEMP"])
    config = ScraperConfig(url, start_page=start_page, max_pages=max_pages,
                           limit=limit, delay=0.5, max_workers=2)
    if "{page}" in parts.path:
        config.url_template = url
    elif re.search(r"/\d+\.html$", parts.path):
        config.url_template = parts._replace(
            path=re.sub(r"/\d+\.html$", "/{page}.html", parts.path)
        ).geturl()
    elif parts.path.endswith(".html"):
        config.url_template = url
        config.max_pages = 1

    movies = scrape_all(config)
    if not movies:
        raise SystemExit("Parser found no rows. The previous published result was preserved.")

    result = {
        "source": source,
        "request_id": os.environ["REQUEST_ID"],
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "movies": movies,
    }
    (output_dir / "movie-result.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )


if __name__ == "__main__":
    main()
