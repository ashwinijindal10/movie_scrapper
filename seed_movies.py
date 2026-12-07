import json
import unicodedata
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit, urlencode, quote

import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup
from urllib3.util import Retry
from requests.adapters import HTTPAdapter

# Configuration holding defaults and thread setups
IMDB_API_URL = os.getenv("IMDB_API_URL", "").strip().rstrip("/")
IMDB_API_AUTH = os.getenv("IMDB_API_AUTH", "")  # username|password
IMDB_AUTH_APP = "ImdbMysqlAuth"
IMDB_LOGIN_PATH = "/api/authentication/login"
IMDB_CATALOG_PATH = "/api/imdb/catalog/"
IMDB_TIMEOUT = (5, 15)
IMDB_YEAR = re.compile(r"\s*[\[(]((?:18|19|20)[0-9]{2})[\])]|\s+((?:18|19|20)[0-9]{2})$")


def lookup_key(name):
    # Keep normalization identical to imdb_sync.py. Ignore release descriptors after year.
    matches = list(IMDB_YEAR.finditer(name.strip()))
    if not matches:
        return None
    match = next((m for m in matches if m.group(1)), matches[-1])
    title = unicodedata.normalize("NFKD", name.strip()[:match.start()]).lower()
    title = "".join(c if c.isalnum() else " " for c in title
                    if not unicodedata.category(c).startswith("M"))
    title = " ".join(title.split())
    return (title, int(match.group(1) or match.group(2))) if title else None


def resolve_matches(row, exact):
    """Use category first, then release descriptors. Never guess between peers."""
    if len(exact) <= 1:
        return exact
    name = row.get("name") or row.get("Name") or ""
    year = IMDB_YEAR.search(name)
    descriptors = name[year.end():] if year else ""
    for hint in (row.get("category"), descriptors):
        text = re.sub(r"[-_]+", " ", str(hint or "")).lower()
        series = bool(re.search(r"\b(?:series|webseries|miniseries|seasons?|episodes?|tv\s*shows?|s\d{1,2}(?:e\d+)?)\b", text))
        movie = bool(re.search(r"\b(?:movies?|films?)\b", text))
        if movie == series:
            continue
        kinds = ("movie", "tvMovie") if movie else ("tvSeries", "tvMiniSeries")
        return [item for item in exact if item.get("kind") in kinds]
    return exact


def enrich_ratings(rows):
    print(f"IMDb lookup v4: {len(rows)} candidate rows", flush=True)
    base = IMDB_API_URL
    user, _, password = IMDB_API_AUTH.partition("|")
    if not re.fullmatch(r"https://[a-zA-Z0-9.-]+(?::[0-9]{1,5})?", base) or not user or not password:
        raise SystemExit("IMDb configuration invalid. Check Main variable IMDB_API_URL (HTTPS origin) and secret IMDB_API_AUTH (username|password).")
    groups = {}
    for row in rows:
        key = lookup_key(row["name"])
        if key:
            groups.setdefault(key, []).append(row)
    print(f"IMDb distinct keys={len(groups)}, unparsed={len(rows)-sum(map(len,groups.values()))}")
    if not groups:
        print("IMDb warning: no title/year could be extracted.")
        return
    # Never share scraper sessions, headers or cookies with the authenticated catalog.
    with requests.Session() as api:
        def login():
            response = api.post(base + IMDB_LOGIN_PATH, json={
                "username": user, "password": password, "authApp": IMDB_AUTH_APP,
                "sessionType": "bearer"}, timeout=IMDB_TIMEOUT, allow_redirects=False)
            print(f"IMDb login HTTP {response.status_code}")
            if response.status_code != 200:
                raise ValueError("Login failed")
            token = response.json()["accessToken"]
            if not isinstance(token, str) or not token.strip():
                raise ValueError("Invalid token")
            return {"Authorization": "Bearer " + token}

        class FilterRejected(ValueError):
            pass

        headers = {}
        def fetch(params):
            # Use compact JSON and percent-encode spaces, including spaces inside titleKey.
            nonlocal headers
            for attempt in range(2):
                response = api.get(base + IMDB_CATALOG_PATH, headers=headers,
                                   params=urlencode(params, quote_via=quote),
                                   timeout=IMDB_TIMEOUT, allow_redirects=False)
                if response.status_code != 401 or attempt:
                    break
                headers = login()
            if response.status_code != 200:
                print(f"IMDb catalog HTTP {response.status_code} type={response.headers.get('Content-Type')} ray={response.headers.get('CF-Ray')} mitigation={response.headers.get('CF-Mitigated')}")
                if response.status_code in (400,422):
                    raise FilterRejected()
                raise ValueError("catalog HTTP error")
            page = response.json()
            if not isinstance(page, dict) or not isinstance(page.get("items"), list):
                raise ValueError("catalog format")
            return page

        title_only = False
        def search(title, year):
            nonlocal title_only
            q = json.dumps({"titleKey":title,"releaseYear":year},separators=(",",":"),ensure_ascii=False)
            if not title_only:
                try:
                    page = fetch({"q":q,"limit":50})
                except FilterRejected:
                    print("IMDb combined filter rejected. Trying title filter with local year check.")
                    title_only = True
            if title_only:
                q = json.dumps({"titleKey": title}, separators=(",",":"),ensure_ascii=False)
                page = fetch({"q":q,"limit":50})
            exact = [x for x in page["items"] if isinstance(x,dict) and
                     x.get("titleKey")==title and str(x.get("releaseYear"))==str(year)]
            if any(not isinstance(x,dict) or x.get("titleKey") != title for x in page["items"]):
                print("IMDb API returned unrelated titles")
                raise ValueError("filter returned unrelated rows")
            return exact, page.get("hasMore",False)

        stage = "login"
        try:
            headers = login()
            stage = "read first catalog row"
            sample = fetch({"limit":1})["items"]
            if not sample:
                raise SystemExit("IMDb catalog returned zero rows. Check the sync and reader permissions.")
            stage = "verify titleKey and releaseYear filter"
            probe = sample[0]
            if not search(probe["titleKey"], int(probe["releaseYear"]))[0]:
                raise SystemExit("IMDb filter failed to find a known catalog row.")
            print("IMDb catalog filter verified")
        except (requests.RequestException, ValueError, KeyError, TypeError) as exc:
            raise SystemExit(f"IMDb failed during {stage} ({type(exc).__name__}). Previous output preserved.") from None

        matched = errors = consecutive = missing = ambiguous = invalid = 0
        for index, ((title, year), targets) in enumerate(groups.items()):
            try:
                exact, more = search(title, year)
                if index < 5:
                    print(f"IMDb sample {title[:80]!r} ({year}): {len(exact)} exact matches")
                consecutive = 0
                if not exact:
                    missing += len(targets)
                    continue
                if more:
                    ambiguous += len(targets)
                    continue
                for row in targets:
                    choices = resolve_matches(row, exact)
                    if len(choices) != 1:
                        ambiguous += 1
                        continue
                    rating = str(choices[0].get("rating"))
                    if re.fullmatch(r"(?:[1-9](?:\.\d)?|10(?:\.0)?)", rating):
                        row["imdb_rating"] = float(rating)
                        matched += 1
                    else:
                        invalid += 1
            except (requests.RequestException, ValueError, KeyError, TypeError) as exc:
                print(f"IMDb lookup failed for {title[:80]!r} ({year}): {type(exc).__name__}")
                errors += 1
                consecutive += 1
                if consecutive >= 3:
                    print("IMDb stopped after three consecutive API errors. Existing ratings retained.")
                    break
        print(f"IMDb no match={missing}, ambiguous={ambiguous}, invalid rating={invalid}")
        if errors and not matched:
            raise SystemExit("IMDb lookup errors with zero matches. Previous output preserved.")
        print(f"IMDb matched {matched} rows, {errors} lookup errors, {len(groups)} distinct title/year pairs.")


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
    for link in soup.select("a[href]"):
        target = urlsplit(urljoin(base_url, link["href"]))
        if target.hostname != urlsplit(base_url).hostname or target.scheme not in ("http", "https"):
            continue
        if not re.search(r"/(?:movies?|shows?|tv[-_]?shows?|web[-_]?series|series|episodes?)/[^/]", target.path, re.I):
            continue
        text = " ".join(link.stripped_strings)
        image = link.find("img")
        title = re.split(r"\b(?:star\s*cast|cast|language|length)\s*:", text, flags=re.I)[0].strip()
        title = title or link.get("title") or (image and image.get("alt"))
        if not title:
            continue

        def field(pattern):
            match = re.search(pattern, text, flags=re.IGNORECASE)
            return match.group(1).strip() if match else ""

        href = link.get("href", "")
        movie_url = urljoin(base_url, href)

        movies.append({
            "name": title,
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
    def collect(page, response, soup):
        items = parse_listing_page_movies(soup, response.url)
        before = len(raw_movies_list)
        add_raw_items(items)
        print(f"[page {page}] HTTP {response.status_code} final={urlsplit(response.url).path} "
              f"parsed={len(items)} added={len(raw_movies_list)-before} total={len(raw_movies_list)}", flush=True)
        return bool(items)

    collect(config.start_page, first_response, first_soup)
    if not raw_movies_list:
        from collections import Counter
        links = first_soup.select("a[href]")
        paths = Counter(urlsplit(a["href"]).path.strip("/").split("/")[0][:40] for a in links)
        title = first_soup.title.get_text(strip=True)[:90] if first_soup.title else "(none)"
        print(f"[diagnostic] HTTP {first_response.status_code}, title={title!r}, links={len(links)}, path prefixes={paths.most_common(10)!r}", flush=True)

    # Collect list references sequentially to respect the pagination route
    for page in range(config.start_page + 1, end_page + 1):
        if config.limit > 0 and len(raw_movies_list) >= config.limit:
            break
        try:
            time.sleep(config.delay)
            p_url = config.url_template.format(page=page)
            res = session.get(p_url, timeout=15)
            if res.status_code != 200:
                print(f"[page {page}] HTTP {res.status_code}, skipped", flush=True)
                continue
            if not collect(page, res, BeautifulSoup(res.text, "html.parser")):
                if config.max_pages > 0:
                    print(f"[page {page}] No matching links, checking next configured page")
                    continue
                print(f"[page {page}] No matching links, ending automatic pagination")
                break
        except Exception as e:
            print(f"[!] Skipping catalog page {page} due to failure: {e}")

    print(f"[pagination] unique={len(raw_movies_list)} limit={config.limit} max_pages={config.max_pages}", flush=True)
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


def movie_key(name):
    return " ".join(name.split()).lower()


def merge_catalog(previous, movies, source, request_id, now):
    if previous.get("source", source) != source:
        raise ValueError("Catalog source mismatch")
    catalog = {}
    defaults = dict(name="", url="", cast="", language="", length="",
                    category="Unknown", genres="", loc="[]", imdb_rating=None)

    def add(row):
        key = movie_key(row.get("name") or row.get("Name") or "")
        if not key:
            raise ValueError("Missing movie name")
        old = catalog.get(key, {})
        merged = {**defaults, **old}
        for field, value in row.items():
            if value in (None, "", [], "[]", "Unknown") and merged.get(field):
                continue
            if field == "loc" and isinstance(value, list):
                value = json.dumps(value, ensure_ascii=False)
            merged[field] = value
        merged["name"] = old.get("name") or row.get("name") or row["Name"]
        merged["first_seen"] = old.get("first_seen") or row.get("first_seen") or previous.get("generated_at") or now
        merged.setdefault("last_updated", previous.get("generated_at") or now)
        catalog[key] = merged

    for row in previous["movies"]:
        add(row)
    before = catalog.copy()
    for row in movies:
        add(row)
    # Refresh scraped titles and backfill missing ratings in the merged catalog.
    current = {movie_key(m.get("name") or m.get("Name")) for m in movies}
    for k in list(catalog):
        catalog[k] = catalog[k].copy()
    enrich_ratings([r for k, r in catalog.items() if k in current or not r.get("imdb_rating")])
    updated = 0
    for key, row in catalog.items():
        if key in before and row != before[key]:
            updated += 1
            row["last_updated"] = now
        elif key not in before:
            row["first_seen"] = row["last_updated"] = now
    return {**previous, "source": source, "request_id": request_id,
            "generated_at": now, "total_movies": len(catalog),
            "new_movies": len(catalog) - len(before), "updated_movies": updated,
            "movies": list(catalog.values())}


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

    path = Path("output") / f"{source}_data.json"
    previous = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {"movies": []}
    result = merge_catalog(previous, movies, source, os.environ["REQUEST_ID"],
                           datetime.now(timezone.utc).isoformat())
    (output_dir / "movie-result.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )


if __name__ == "__main__":
    main()
