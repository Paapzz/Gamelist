import gzip
import json
import os
import random
import re
import sys
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime

BASE_URL = "https://howlongtobeat.com"
GAMES_LIST_FILE = os.environ.get("HLTB_INDEX_FILE", "index.html")
OUTPUT_DIR = os.environ.get("HLTB_OUTPUT_DIR", "hltb_data")
OUTPUT_FILE = os.path.join(OUTPUT_DIR, "hltb_data.json")
PROGRESS_FILE = os.environ.get(
    "HLTB_PROGRESS_FILE", os.path.join(OUTPUT_DIR, "progress.json"))
CHUNK_INDEX = int(os.environ.get("CHUNK_INDEX", "0"))
CHUNK_SIZE = int(os.environ.get("CHUNK_SIZE", "350"))
DEBUG = os.environ.get("HLTB_DEBUG", "").lower() in ("1", "true", "yes")
DELAY_MIN = float(os.environ.get("HLTB_DELAY_MIN", "5.0"))
DELAY_MAX = float(os.environ.get("HLTB_DELAY_MAX", "9.0"))
PAUSE_PROB = float(os.environ.get("HLTB_PAUSE_PROB", "0.15"))
PAUSE_MIN = float(os.environ.get("HLTB_PAUSE_MIN", "12.0"))
PAUSE_MAX = float(os.environ.get("HLTB_PAUSE_MAX", "30.0"))
RETRY_AFTER_DAYS = float(os.environ.get("HLTB_RETRY_AFTER_DAYS", "180"))
UA = os.environ.get(
    "HLTB_UA",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")

MAX_RETRIES = 4
MAX_CONSECUTIVE_403 = 5
PAGE_SIZE = 20
MAX_QUERIES = 3
YEAR_TIGHT = 1
YEAR_LOOSE = 2


class BlockedError(Exception):
    """Raised when the site persistently refuses requests (IP-level block)."""


def log(msg):
    try:
        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {msg}",
              flush=True)
    except Exception:
        print(msg, flush=True)


def debug(msg):
    if DEBUG:
        log("  DEBUG " + msg)


class Http:
    def __init__(self):
        self.token = None
        self.consecutive_403 = 0
        self.search_403 = 0
        self.search_blocked = False

    def _base_headers(self):
        return {"User-Agent": UA, "Accept-Language": "en-US",
                "Accept": "*/*"}

    def _open(self, url, data=None, headers=None, method=None):
        req = urllib.request.Request(url, data=data, headers=headers,
                                     method=method)
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                body = r.read()
                if r.headers.get("Content-Encoding") == "gzip":
                    body = gzip.decompress(body)
                return r.status, body.decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            try:
                body = e.read().decode("utf-8", "replace")
            except Exception:
                body = ""
            return e.code, body

    def _throttle(self):
        time.sleep(random.uniform(DELAY_MIN, DELAY_MAX))
        if random.random() < PAUSE_PROB:
            pause = random.uniform(PAUSE_MIN, PAUSE_MAX)
            debug(f"human-like pause {pause:.0f}s")
            time.sleep(pause)

    def get(self, url, referer=None):
        """GET an HTML/JSON page. Returns body text. Retries with backoff."""
        headers = self._base_headers()
        headers["Referer"] = referer or (BASE_URL + "/")
        last_err = None
        for attempt in range(MAX_RETRIES):
            self._throttle()
            try:
