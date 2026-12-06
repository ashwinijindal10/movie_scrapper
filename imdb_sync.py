"""Monthly IMDb synchronization through MySQL REST Service."""
import os

SCRIPT_VERSION = "mrs-diagnostic-5"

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
# ===== END CONFIGURATION =====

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

def key(s):
    return ' '.join(''.join(c if c.isalnum() else ' ' for c in unicodedata.normalize(NORMALIZATION,s).lower() if not unicodedata.category(c).startswith(MARK_PREFIX)).split())

def rows(path):
    with gzip.open(path,'rt',encoding=ENCODING,newline='') as stream:
        yield from csv.DictReader(stream,delimiter=DELIMITER,quoting=csv.QUOTE_NONE)

def matches(folder):
    with sqlite3.connect(folder/INDEX_FILE) as db:
        db.execute(CREATE_INDEX_SQL)
        db.executemany(INSERT_RATING_SQL,((r[ID_FIELD],r[SCORE_FIELD],int(r[VOTE_FIELD])) for r in rows(folder/RATINGS_FILE)))
        db.commit()
        for t in rows(folder/TITLES_FILE):
            if t[TYPE_FIELD] not in TITLE_TYPES or not t[YEAR_FIELD].isdigit():
                continue
            r=db.execute(LOOKUP_RATING_SQL,(t[ID_FIELD],)).fetchone()
            if r:
                for name in sorted({key(t[k]) for k in TITLE_FIELDS if t[k]!=MISSING_VALUE}):
                    if name and len(name)<= MAX_TITLE_LENGTH:
                        yield (name,int(t[YEAR_FIELD]),t[ID_FIELD],t[TYPE_FIELD],*r)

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
                    return r.json() if r.content else {}
                delay = r.headers.get("Retry-After", "")
            except requests.RequestException as exc:
                print(f"{method} attempt {attempt+1}: {type(exc).__name__}", flush=True)
                if attempt == MAX_ATTEMPTS - 1:
                    raise RuntimeError(f"{method} failed: {type(exc).__name__}") from None
                delay = ""
            time.sleep(min(120,int(delay)) if delay.isdigit() else BACKOFF_BASE**attempt)
        raise RuntimeError(f'{method} did not complete after {MAX_ATTEMPTS} attempts')

    def put(row):
        k,y,i,kind,rating,votes=row
        path=sync+'/'+KEY_SEPARATOR.join(quote(str(v),safe='') for v in (k,y,i))
        request(UPSERT_METHOD,path,json={KIND:kind, RATING:float(rating), VOTES:votes})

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
                sample=list(itertools.islice(matches(folder), BATCH_SIZE))
                if not sample: raise ValueError('No matching titles')
                print('Read catalog and parsed sample. No writes.')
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
            stream=matches(folder)
            for batch in iter(lambda:list(itertools.islice(stream, BATCH_SIZE)),[]):
                todo=[r for r in batch if old.get(r[:3])!=(r[3],float(r[4]),r[5])]
                if todo and changed == 0:
                    print("Checking write access with first real upsert")
                    put(todo.pop(0))
                    changed += 1
                    print("First upsert succeeded")
                for start in range(0, len(todo), MAX_WORKERS):
                    for _ in pool.map(put, todo[start:start + MAX_WORKERS]):
                        changed += 1
                total+=len(batch)
                if total % LOG_INTERVAL==0: print('Checked',total,'upserted',changed)
        if not total: raise ValueError('No matching titles')
        print('Checked',total,'upserted',changed,'unchanged',total-changed)

if __name__=='__main__': main()
