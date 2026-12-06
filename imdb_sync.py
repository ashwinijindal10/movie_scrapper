"""Monthly IMDb synchronization through MySQL REST Service."""
import os

SCRIPT_VERSION = "mrs-validated-7"

# ===== CONFIGURATION AND CONSTANTS =====
# API origin example: https://imdb-api.bringmyworld.tech
# MySQL REST Service. Credentials come from the IMDB_API_AUTH secret at runtime.
IMDB_API_URL = os.getenv("IMDB_API_URL", "").strip().rstrip("/")
IMDB_API_AUTH = os.getenv("IMDB_API_AUTH", "")  # username|password
DRY_RUN = os.getenv("DRY_RUN", "true").strip().lower() != "false"
LOGIN_PATH = "/api/authentication/login"
SYNC_PATH = "/api/imdb/catalog"  # Confirm the published table route.
AUTH_APP = "ImdbMysqlAuth"

# IMDb datasets
DATASET_BASE_URL = "https://datasets.imdbws.com/"
RATINGS_FILE = "title.ratings.tsv.gz"
TITLES_FILE = "title.basics.tsv.gz"
TITLE_TYPES = ("movie", "tvMovie", "tvSeries", "tvMiniSeries")
MAX_TITLE_LENGTH = 512

# Processing and network settings. Timeouts are (connect, read) in seconds.
PAGE_SIZE = 1000
BATCH_SIZE = 1000
MAX_WORKERS = 12
MAX_ATTEMPTS = 5
LOG_INTERVAL = 10000
CHUNK_SIZE = 1024 * 1024
LOGIN_TIMEOUT = (15, 120)
API_TIMEOUT = (15, 90)
DOWNLOAD_TIMEOUT = (20, 180)


# Authentication and HTTP
AUTH_SEPARATOR = '|'
SESSION_TYPE = 'bearer'
TOKEN_FIELD = 'accessToken'
AUTH_HEADER = 'Authorization'
TOKEN_PREFIX = 'Bearer '
READ_METHOD = 'GET'
UPSERT_METHOD = 'PUT'
REQUIRED_SCHEME = 'https'

# REST response and column names
ITEMS = 'items'
HAS_MORE = 'hasMore'
LIMIT_PARAM = 'limit'
OFFSET_PARAM = 'offset'
TITLE_KEY = 'titleKey'
YEAR = 'releaseYear'
IMDB_ID = 'imdbId'
KIND = 'kind'
RATING = 'rating'
VOTES = 'votes'

# IMDb input and temporary index
ENCODING = 'utf8'
DELIMITER = '\t'
NORMALIZATION = 'NFKD'
MARK_PREFIX = 'M'
INDEX_FILE = 'index.db'
ID_FIELD = 'tconst'
SCORE_FIELD = 'averageRating'
VOTE_FIELD = 'numVotes'
TYPE_FIELD = 'titleType'
YEAR_FIELD = 'startYear'

SUCCESS_CODES = (200, 201, 204)
RETRY_CODES = (429, 500, 502, 503, 504)
UNAUTHORIZED = 401
BACKOFF_BASE = 2
FOLLOW_REDIRECTS = False
TITLE_FIELDS = ("primaryTitle", "originalTitle")
MISSING_VALUE = r"\N"
KEY_SEPARATOR = ","

# SQLite statements
CREATE_INDEX_SQL = 'CREATE TABLE ratings(id TEXT PRIMARY KEY, rating TEXT, votes INTEGER) WITHOUT ROWID'
INSERT_RATING_SQL = 'INSERT INTO ratings VALUES(?,?,?)'
LOOKUP_RATING_SQL = 'SELECT rating,votes FROM ratings WHERE id=?'
LINKS = "links"
RELATION = "rel"
NEXT_PAGE = "next"
USERNAME_FIELD = "username"
PASSWORD_FIELD = "password"
APP_FIELD = "authApp"
SESSION_FIELD = "sessionType"
ID_PATTERN = r"tt[0-9]{7,18}"
YEAR_PATTERN = r"[1-9][0-9]{3}"
RATING_PATTERN = r"(?:[1-9](?:[.][0-9])?|10(?:[.]0)?)"
VOTES_PATTERN = r"[0-9]{1,10}"
MAX_VOTES = 4294967295
FIELDS = (TITLE_KEY, YEAR, IMDB_ID, KIND, RATING, VOTES)
STAGE_SQL = "CREATE TABLE staged(k TEXT,y INTEGER,i TEXT,t TEXT,r REAL,v INTEGER, PRIMARY KEY(k,y,i)) WITHOUT ROWID"
ADD_SQL = "INSERT INTO staged VALUES (?,?,?,?,?,?)"
SCAN_SQL = "SELECT k,y,i,t,r,v FROM staged"
# ===== END CONFIGURATION =====

import re
from decimal import Decimal
from contextlib import closing
import csv
import gzip
import itertools
import sqlite3
import tempfile
import threading
import time
import unicodedata
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import quote, urlsplit

def key(text):
    normalized = unicodedata.normalize(NORMALIZATION, text).lower()
    cleaned = "".join(c if c.isalnum() else " " for c in normalized
                      if not unicodedata.category(c).startswith(MARK_PREFIX))
    return " ".join(cleaned.split())


def check_rating(i, rating, votes):
    if not isinstance(i, str) or not re.fullmatch(ID_PATTERN, i):
        raise ValueError("Invalid IMDb ID")
    if not re.fullmatch(RATING_PATTERN, str(rating)):
        raise ValueError(f"Invalid rating for {i}")
    if not re.fullmatch(VOTES_PATTERN, str(votes)) or int(votes) > MAX_VOTES:
        raise ValueError(f"Invalid vote count for {i}")
    return i, float(Decimal(str(rating))), int(votes)


def validate(row):
    k, y, i, kind, rating, votes = row
    if not isinstance(k, str) or not 0 < len(k) <= MAX_TITLE_LENGTH or key(k) != k:
        raise ValueError("Invalid normalized title key")
    if not re.fullmatch(YEAR_PATTERN, str(y)) or kind not in TITLE_TYPES:
        raise ValueError("Invalid release year or title type")
    return (k, int(y), i, kind, *check_rating(i, rating, votes)[1:])


def payload(row):
    # The URL and JSON body must always carry identical primary keys.
    values = validate(row)
    suffix = KEY_SEPARATOR.join(quote(str(v), safe="") for v in values[:3])
    return SYNC_PATH.rstrip("/") + "/" + suffix, dict(zip(FIELDS, values, strict=True))


def rows(path, required):
    with gzip.open(path, "rt", encoding=ENCODING, newline="") as stream:
        reader = csv.DictReader(stream, delimiter=DELIMITER, quoting=csv.QUOTE_NONE)
        headers = reader.fieldnames or []
        if len(headers) != len(set(headers)) or not set(required).issubset(headers):
            raise ValueError(f"Unexpected headers in {path.name}")
        for row in reader:
            if None in row or None in row.values():
                raise ValueError(f"Malformed {path.name} line {reader.line_num}")
            yield row


def matches(folder):
    with closing(sqlite3.connect(folder / INDEX_FILE)) as db:
        db.execute(CREATE_INDEX_SQL)
        ratings = rows(folder / RATINGS_FILE, (ID_FIELD, SCORE_FIELD, VOTE_FIELD))
        db.executemany(INSERT_RATING_SQL, (check_rating(r[ID_FIELD], r[SCORE_FIELD],
                                                     r[VOTE_FIELD]) for r in ratings))
        db.commit()
        for t in rows(folder / TITLES_FILE, (ID_FIELD, TYPE_FIELD, YEAR_FIELD, *TITLE_FIELDS)):
            if t[TYPE_FIELD] not in TITLE_TYPES or t[YEAR_FIELD] == MISSING_VALUE:
                continue
            rating = db.execute(LOOKUP_RATING_SQL, (t[ID_FIELD],)).fetchone()
            if not rating:
                continue
            names = {key(t[field]) for field in TITLE_FIELDS if t[field] != MISSING_VALUE}
            for name in sorted(names):
                if name and len(name) <= MAX_TITLE_LENGTH:
                    yield validate((name, t[YEAR_FIELD], t[ID_FIELD], t[TYPE_FIELD], *rating))


def stage(folder):
    # Exhaust both gzip streams and verify all candidate rows before the first PUT.
    with closing(sqlite3.connect(folder / "stage.db")) as db:
        db.execute(STAGE_SQL)
        db.executemany(ADD_SQL, matches(folder))
        db.commit()
        count = db.execute("SELECT COUNT(*) FROM staged").fetchone()[0]
        if not count:
            raise ValueError("No matching titles")
        print("Validated title keys:", count)
        yield from db.execute(SCAN_SQL)


def main():
    import requests
    print(f"IMDb sync {SCRIPT_VERSION} | commit {os.getenv('GITHUB_SHA', 'local')}",flush=True)
    base = IMDB_API_URL
    url = urlsplit(base)
    if url.scheme != REQUIRED_SCHEME or not url.hostname or url.username is not None or url.path or url.query or url.fragment:
        raise SystemExit('IMDB_API_URL must be an HTTPS origin without a path')
    username, _, password = IMDB_API_AUTH.rstrip("\r\n").partition(AUTH_SEPARATOR)
    username = username.strip()
    if username.startswith(('"', "'")) or username.endswith(chr(92)):
        raise SystemExit("Use username|password without wrapping quotes or a backslash before |")
    if not username.strip() or not password:
        raise SystemExit('Set IMDB_API_AUTH to username|password')
    login = LOGIN_PATH
    sync = SYNC_PATH
    dry = DRY_RUN
    session = requests.Session()

    def post(path, body):
        r = session.post(base+path,json=body,timeout=LOGIN_TIMEOUT,allow_redirects=FOLLOW_REDIRECTS)
        if not 200 <= r.status_code < 300:
            info = {k: r.headers.get(k, "-")[:100] for k in
                    ("Server", "Content-Type", "CF-Ray", "CF-Mitigated")}
            text = r.text.lower()
            if info["CF-Mitigated"] == "challenge" or "cf-chl-" in text:
                reason = "Cloudflare challenge"
            elif "cloudflare" in text and "blocked" in text:
                reason = "Possible Cloudflare block"
            elif "access denied" in text or "invalid credentials" in text:
                reason = "Access denied by responding service"
            else:
                reason = "Origin of denial unconfirmed"
            raise RuntimeError(f"Login HTTP {r.status_code} at {url.hostname}{path} | {reason} | {info}")
        return r.json()

    def auth():
        token=post(login,{USERNAME_FIELD:username, PASSWORD_FIELD:password,
                              APP_FIELD:AUTH_APP, SESSION_FIELD:SESSION_TYPE})[TOKEN_FIELD]
        if not isinstance(token,str) or not token.strip(): raise ValueError("Missing access token")
        session.headers[AUTH_HEADER]=TOKEN_PREFIX+token

    local=threading.local()
    lock=threading.Lock()

    def request(method, path, **kwargs):
        if not hasattr(local,'client'):
            local.client=requests.Session()
        for attempt in range(MAX_ATTEMPTS):
            with lock:
                token=session.headers[AUTH_HEADER]
            try:
                r=local.client.request(method,base+path,headers={AUTH_HEADER:token},
                                       timeout=API_TIMEOUT,allow_redirects=FOLLOW_REDIRECTS,**kwargs)
                if r.status_code not in SUCCESS_CODES:
                    ray = r.headers.get("CF-Ray", "-")
                    mitigation = r.headers.get("CF-Mitigated", "-")
                    mime = r.headers.get("Content-Type", "-").split(";")[0]
                    reason = "Cloudflare challenge" if mitigation == "challenge" else "Catalog request failed"
                    if "json" in mime:
                        try:
                            error = r.json()
                            if isinstance(error, dict):
                                for field in ("code", "errorCode", "title", "detail", "message"):
                                    value = error.get(field)
                                    if isinstance(value, (str, int)):
                                        text = " ".join(str(value).split())
                                        for secret in (token, token.removeprefix(TOKEN_PREFIX), password):
                                            if secret:
                                                text = text.replace(secret, "[redacted]")
                                        if not any(k in text.lower() for k in ("password", "bearer ", "accesstoken")):
                                            reason += f" | {field}={text[:240]}"
                        except ValueError:
                            pass
                    diagnostic = (f"{method} {sync} HTTP {r.status_code} | attempt {attempt+1}/{MAX_ATTEMPTS} | "
                                  f"{reason} | Content-Type={mime} CF-Ray={ray} CF-Mitigated={mitigation} "
                                  f"Retry-After={r.headers.get('Retry-After','-')}")
                    print(diagnostic, flush=True)
                    if attempt == MAX_ATTEMPTS - 1 or (r.status_code != UNAUTHORIZED and r.status_code not in RETRY_CODES):
                        raise RuntimeError(diagnostic)
                if r.status_code == UNAUTHORIZED and attempt < MAX_ATTEMPTS - 1:
                    with lock:
                        if token==session.headers[AUTH_HEADER]: auth()
                    continue
                if r.status_code in SUCCESS_CODES:
                    if method == UPSERT_METHOD and not r.content:
                        return {}
                    if "html" in r.headers.get("Content-Type", "").lower():
                        raise RuntimeError("Unexpected HTML response from catalog")
                    try:
                        return r.json()
                    except ValueError:
                        raise RuntimeError("Expected JSON from catalog") from None
                delay = r.headers.get("Retry-After", "")
            except requests.RequestException as exc:
                print(f"{method} attempt {attempt+1}: {type(exc).__name__}", flush=True)
                if attempt == MAX_ATTEMPTS - 1:
                    raise RuntimeError(f"{method} failed: {type(exc).__name__}") from None
                delay = ""
            time.sleep(min(120,int(delay)) if delay.isdigit() else BACKOFF_BASE**attempt)
        raise RuntimeError(f'{method} did not complete after {MAX_ATTEMPTS} attempts')

    def put(row, verify=False):
        path, body = payload(row)
        request(UPSERT_METHOD, path, json=body)
        if verify:
            saved = request(READ_METHOD, path)
            if not isinstance(saved, dict) or not all(field in saved for field in FIELDS):
                raise RuntimeError("PUT accepted but GET did not return all six catalog fields")
            if validate(tuple(saved[field] for field in FIELDS)) != validate(row):
                raise RuntimeError("First upsert read-back mismatch. Stopping before parallel writes.")

    print("Checking REST login before downloading IMDb files")
    auth()
    print("Login succeeded")
    with tempfile.TemporaryDirectory() as tmp:
        folder=Path(tmp)
        for name in (RATINGS_FILE,TITLES_FILE):
            print('Downloading',name)
            for attempt in range(MAX_ATTEMPTS):
                try:
                    with requests.get(DATASET_BASE_URL + name,stream=True,timeout=DOWNLOAD_TIMEOUT) as r:
                        r.raise_for_status()
                        with (folder/name).open('wb') as out:
                            for chunk in r.iter_content(CHUNK_SIZE): out.write(chunk)
                    break
                except requests.RequestException:
                    if attempt == MAX_ATTEMPTS-1: raise
                    time.sleep(BACKOFF_BASE**attempt)
        old={}
        offset=0
        while True:
            page=request(READ_METHOD,sync.rstrip("/")+"/",params={LIMIT_PARAM:PAGE_SIZE,OFFSET_PARAM:offset})
            items=page[ITEMS]
            if not isinstance(items,list): raise ValueError("Expected catalog items array")
            for entry in items:
                missing=set((TITLE_KEY,YEAR,IMDB_ID,KIND,RATING,VOTES)).difference(entry)
                if missing: raise ValueError(f"Missing REST fields: {sorted(missing)}")
            if dry:
                sample=list(itertools.islice(stage(folder), BATCH_SIZE))
                for row in sample: payload(row)
                if not sample: raise ValueError('No matching titles')
                print('Validated datasets and built sample requests. No writes.')
                return
            previous=len(old)
            for a in items:
                old[(a[TITLE_KEY],int(a[YEAR]),a[IMDB_ID])]=(a[KIND],float(a[RATING]),int(a[VOTES]))
            more=page.get(HAS_MORE)
            if more is None:
                more=any(link.get(RELATION)==NEXT_PAGE for link in page.get(LINKS,[]))
                if not more and not page.get(LINKS): more=bool(items)
            if not more: break
            if len(old)==previous: raise ValueError('Catalog pagination did not advance')
            offset+=len(items)
        print('Existing title keys:',len(old))
        changed=total=0
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
            stream=stage(folder)
            for batch in iter(lambda:list(itertools.islice(stream, BATCH_SIZE)),[]):
                todo=[r for r in batch if old.get(r[:3])!=(r[3],float(r[4]),r[5])]
                if todo and changed == 0:
                    print("Checking write access with first real upsert")
                    put(todo.pop(0), verify=True)
                    changed += 1
                    print("First upsert verified")
                for start in range(0, len(todo), MAX_WORKERS):
                    for _ in pool.map(put, todo[start:start + MAX_WORKERS]):
                        changed += 1
                total+=len(batch)
                if total % LOG_INTERVAL==0: print('Checked',total,'upserted',changed)
        if not total: raise ValueError('No matching titles')
        print('Checked',total,'upserted',changed,'unchanged',total-changed)

if __name__=='__main__': main()
