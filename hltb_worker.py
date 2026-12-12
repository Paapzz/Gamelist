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
                status, body = self._open(url, headers=headers)
                if status == 200:
                    self.consecutive_403 = 0
                    return body
                last_err = f"HTTP {status}"
                if status == 403:
                    self.consecutive_403 += 1
                    if self.consecutive_403 >= MAX_CONSECUTIVE_403:
                        raise BlockedError(
                            f"{self.consecutive_403} consecutive 403s — "
                            f"treating as IP block")
                    log(f"  403 on {url}; backing off 20s")
                    time.sleep(20)
                    continue
                if status == 404:
                    return None
                if status < 500:
                    log(f"  HTTP {status} on {url}; giving up")
                    return None
            except BlockedError:
                raise
            except (urllib.error.URLError, OSError, TimeoutError) as e:
                last_err = str(e)
            wait = 5 * (2 ** attempt) + random.uniform(0, 3)
            log(f"  retry {attempt + 1}/{MAX_RETRIES} for {url} "
                f"({last_err}) in {wait:.0f}s")
            time.sleep(wait)
        log(f"  FAILED {url} after retries ({last_err})")
        return None

    def init_token(self):
        """GET /api/search/site/init -> search token (WAF requires Referer)."""
        url = (BASE_URL + "/api/search/site/init?t="
               + str(int(time.time() * 1000)))
        body = self.get(url, referer=BASE_URL + "/")
        if not body:
            return None
        try:
            self.token = json.loads(body).get("token")
        except (json.JSONDecodeError, AttributeError):
            self.token = None
        if self.token:
            debug("search token acquired")
        else:
            log("  WARNING: could not acquire search token")
        return self.token

    def search(self, terms, page=1):
        """POST /api/search/site -> list of result items (or [] on failure)."""
        if self.search_blocked:
            return []
        if not self.token:
            self.init_token()
        if not self.token:
            return []
        payload = {
            "searchType": "games",
            "searchTerms": terms,
            "searchPage": page,
            "size": PAGE_SIZE,
            "searchOptions": {
                "games": {
                    "userId": 0,
                    "platform": {"mode": "include", "values": []},
                    "sortCategory": "popular",
                    "rangeCategory": "main",
                    "rangeTime": {"min": None, "max": None},
                    "gameplay": {
                        "perspective": {"mode": "include", "values": []},
                        "flow": {"mode": "include", "values": []},
                        "genre": {"mode": "include", "values": []}},
                    "year": {"mode": "include", "values": []},
                    "modifier": ""},
                "users": {"sortCategory": "postcount"},
                "lists": {"sortCategory": "follows"},
                "filter": "", "sort": 0, "randomizer": 0},
            "useCache": True,
        }
        referer = BASE_URL + "/?q=" + urllib.parse.quote(" ".join(terms))
        for attempt in range(2):
            self._throttle()
            headers = self._base_headers()
            headers.update({"Content-Type": "application/json",
                            "Origin": BASE_URL, "Referer": referer,
                            "x-auth-token": self.token})
            try:
                status, body = self._open(
                    BASE_URL + "/api/search/site",
                    data=json.dumps(payload).encode("utf-8"),
                    headers=headers, method="POST")
                if status == 200:
                    self.search_403 = 0
                    data = json.loads(body)
                    return data.get("data", []) or []
                if status in (401, 403):
                    if status == 403:
                        self.search_403 += 1
                        if self.search_403 >= MAX_CONSECUTIVE_403:
                            self.search_blocked = True
                            log(f"  search API BLOCKED: {self.search_403} "
                                f"consecutive 403s — degrading the rest of "
                                f"the chunk to tier D (game pages)")
                            return []
                    else:
                        self.search_403 = 0
                    log(f"  search {status}; refreshing token")
                    self.token = None
                    self.init_token()
                    if not self.token:
                        return []
                    continue
                log(f"  search HTTP {status} for {terms}")
                return []
            except BlockedError:
                raise
            except (urllib.error.URLError, OSError, TimeoutError,
                    json.JSONDecodeError) as e:
                log(f"  search network error ({e}); retrying")
                time.sleep(5 * (attempt + 1))
        return []
ROMAN = {"i": 1, "ii": 2, "iii": 3, "iv": 4, "v": 5, "vi": 6, "vii": 7,
         "viii": 8, "ix": 9, "x": 10}
STOPWORDS = {"the", "a", "an", "of", "in", "at", "on", "to", "and", "for",
             "with"}


def strip_diacritics(s):
    """Pokémon -> Pokemon (NFKD, drop combining marks)."""
    return "".join(c for c in unicodedata.normalize("NFKD", s)
                   if not unicodedata.combining(c))


def normalize_title(s):
    if not s:
        return ""
    s = strip_diacritics(str(s)).lower()
    s = s.replace("&", " and ")
    s = re.sub(r"[^a-z0-9]+", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def roman_convert(s):
    """Convert standalone roman-numeral tokens to arabic.

    Guard rules avoid eating the English word 'I': convert a token only if
    it is multi-char, or the last token, or the title contains a digit.
    Input must be an already-normalized string.
    """
    toks = s.split(" ")
    if not toks:
        return s
    has_digit = any(t.isdigit() for t in toks)
    out = []
    for idx, t in enumerate(toks):
        if (t in ROMAN and (len(t) >= 2 or idx == len(toks) - 1
                            or has_digit)):
            out.append(str(ROMAN[t]))
        else:
            out.append(t)
    return " ".join(out)


def jaro_distance(s1, s2):
    if s1 == s2:
        return 1.0
    len1, len2 = len(s1), len(s2)
    if len1 == 0 or len2 == 0:
        return 0.0
    max_dist = (max(len1, len2) // 2) - 1
    match = 0
    hash_s1 = [0] * len1
    hash_s2 = [0] * len2
    for i in range(len1):
        for j in range(max(0, i - max_dist), min(len2, i + max_dist + 1)):
            if s1[i] == s2[j] and hash_s2[j] == 0:
                hash_s1[i] = 1
                hash_s2[j] = 1
                match += 1
                break
    if match == 0:
        return 0.0
    t = 0
    point = 0
    for i in range(len1):
        if hash_s1[i]:
            while hash_s2[point] == 0:
                point += 1
            if s1[i] != s2[point]:
                t += 1
            point += 1
    t //= 2
    return (match / len1 + match / len2 + (match - t) / match) / 3.0


def jaro_winkler(s1, s2):
    jaro = jaro_distance(s1, s2)
    if jaro > 0.7:
        prefix = 0
        for i in range(min(len(s1), len(s2))):
            if s1[i] == s2[i]:
                prefix += 1
            else:
                break
        jaro += 0.1 * min(4, prefix) * (1 - jaro)
    return jaro


def build_queries(title):
    """Ordered list of search-term lists for a site title.

    Handles " / " multi-title entries, parenthesized subtitles, punctuation.
    Deduplicated by word-set; capped at MAX_QUERIES.
    """
    def words(s):
        toks = re.findall(r"[^\W_]+", s, re.UNICODE)
        seen, out = set(), []
        for t in toks:
            tl = t.lower()
            if tl not in seen:
                seen.add(tl)
                out.append(tl)
        return out[:12]

    candidates = [title]
    no_paren = re.sub(r"\([^)]*\)", " ", title)
    if no_paren.strip() != title.strip():
        candidates.append(no_paren)
    for part in title.split("/"):
        p = part.strip()
        if p:
            candidates.append(p)

    queries, seen_sets = [], set()
    for c in candidates:
        w = words(c)
        if not w:
            continue
        key = tuple(x.lower() for x in w)
        if key in seen_sets:
            continue
        seen_sets.add(key)
        queries.append(w)
        if len(queries) >= MAX_QUERIES:
            break
    return queries


def year_from_date(s):
    """Parse a release year from search results (plain int year, e.g. 2012,
    or '1994') or from game-page dates ('1984-00-00', '2012-04-24').
    '0000-00-00'/0/None/garbage -> None."""
    if s is None:
        return None
    if isinstance(s, (int, float)) and not isinstance(s, bool):
        y = int(s)
        return y if 1970 <= y <= 2100 else None
    if not isinstance(s, str):
        return None
    m = re.match(r"(\d{4})", s.strip())
    if not m:
        return None
    y = int(m.group(1))
    return y if 1970 <= y <= 2100 else None


def alias_parts(alias):
    if not alias or not isinstance(alias, str):
        return []
    return [p.strip() for p in alias.split(",") if p.strip()]


def candidate_names(item):
    """All comparable name strings of a search-result item."""
    names = []
    for field in ("game_name", "game_alias"):
        v = item.get(field)
        if field == "game_name":
            if v:
                names.append(str(v))
        else:
            names.extend(alias_parts(v))
    return names


def name_score(site_title, item):
    """Best Jaro-Winkler over normalized site title (plain + roman-converted)
    against every candidate name variant (plain + roman-converted)."""
    site_n = normalize_title(site_title)
    if not site_n:
        return 0.0
    site_r = roman_convert(site_n)
    best = 0.0
    for nm in candidate_names(item):
        n = normalize_title(nm)
        if not n:
            continue
        r = roman_convert(n)
        for sv in (site_n, site_r):
            best = max(best, jaro_winkler(sv, n), jaro_winkler(sv, r))
        if n == site_n or r == site_r or r == site_n or n == site_r:
            best = 1.0
    return best


def item_popularity(item):
    """Proxy for how 'real' a result is: sum of all playstyle counts."""
    total = 0
    for k, v in item.items():
        if k.endswith("_count") and isinstance(v, (int, float)):
            total += v
    return total


def year_state(site_year, cand_year):
    if site_year is None or cand_year is None:
        return "unknown"
    diff = abs(site_year - cand_year)
    if diff <= YEAR_TIGHT:
        return "match"
    if diff <= YEAR_LOOSE:
        return "close"
    return "off"


def select_tiers(cands, site_title, site_year):
    """Sort candidates into selection tiers (highest priority first).

    Returns list of (tier_name, [items]) — items inside a tier sorted by
    priority. Tier A (year match) is sorted by (year_diff ASC, score DESC):
    an exact-year candidate beats a higher-scoring one year off — e.g. for
    "The Walking Dead" (2012) the 2012 Telltale series (score 0.88) must
    win over "Season 2"/"400 Days" (2013, scores 0.93). Tiers B/C sort by
    (-score, -popularity). An item is a dict: {"item": raw, "score": float,
    "year": int|None, "pop": int}.
    """
    for c in cands:
        c["state"] = year_state(site_year, c["year"])
        c["ydiff"] = (abs(site_year - c["year"])
                      if site_year is not None and c["year"] is not None
                      else 999)
    a = [c for c in cands if c["state"] == "match" and c["score"] >= 0.72]
    b = [c for c in cands if c["state"] == "unknown" and c["score"] >= 0.90]
    c_ = [c for c in cands if c["score"] >= 0.95]
    key_a = lambda c: (c["ydiff"], -c["score"], -c["pop"])
    key_s = lambda c: (-c["score"], -c["pop"])
    tiers = []
    if a:
        tiers.append(("A", sorted(a, key=key_a)))
    if b:
        tiers.append(("B", sorted(b, key=key_s)))
    if c_:
        tiers.append(("C", sorted(c_, key=key_s)))
    return tiers
def fetch_game_page(http, gid):
    """Fetch /game/<id>; return (entry_dict, html) or (None, None).

    entry = pageProps.game.data.game[0] from the __NEXT_DATA__ blob.
    """
    url = f"{BASE_URL}/game/{gid}"
    body = http.get(url, referer=BASE_URL + "/")
    if not body:
        return None, None
    i = body.find("__NEXT_DATA__")
    if i == -1:
        debug(f"game {gid}: no __NEXT_DATA__ in page")
        return None, None
    j = body.find(">", i)
    k = body.find("</script>", j)
    if j == -1 or k == -1:
        return None, None
    try:
        blob = json.loads(body[j + 1:k])
        games = blob["props"]["pageProps"]["game"]["data"]["game"]
        entry = games[0] if games else None
    except (json.JSONDecodeError, KeyError, IndexError, TypeError) as e:
        debug(f"game {gid}: __NEXT_DATA__ parse failure: {e}")
        return None, None
    if not isinstance(entry, dict):
        return None, None
    try:
        if int(entry.get("game_id", -1)) != int(gid):
            debug(f"game {gid}: id mismatch on page "
                  f"({entry.get('game_id')}) — rejecting")
            return None, None
    except (TypeError, ValueError):
        return None, None
    return entry, body


def regional_years(entry):
    """All release years on the game page (world/na/eu/jp), None-safe."""
    years = []
    for field in ("release_world", "release_na", "release_eu", "release_jp"):
        y = year_from_date(entry.get(field))
        if y is not None:
            years.append(y)
    return years


def year_gate_ok(entry, site_year, tol=YEAR_TIGHT):
    """User rule: a game may have several regional release dates; the year
    matches if ANY of them is within `tol` of the list's year. Unknown site
    year -> always ok."""
    if site_year is None:
        return True
    years = regional_years(entry)
    if not years:
        return False
    return any(abs(y - site_year) <= tol for y in years)


def parse_time_to_hours(time_str):
    """'Xh Ym' / 'X.Yh' / plain number (hours) -> (hours:int, minutes:int)."""
    if not time_str or time_str == "N/A":
        return 0, 0
    time_str = time_str.replace("Hours", "").strip()
    hours_match = re.search(r"(\d+(?:\.\d+)?)h", time_str)
    minutes_match = re.search(r"(\d+)m", time_str)
    hours = float(hours_match.group(1)) if hours_match else 0
    minutes = int(minutes_match.group(1)) if minutes_match else 0
    if hours == 0 and minutes == 0:
        number_match = re.search(r"(\d+(?:\.\d+)?)", time_str)
        if number_match:
            hours = float(number_match.group(1))
    if hours != int(hours):
        minutes += int((hours - int(hours)) * 60)
        hours = int(hours)
    return hours, minutes


def round_time(time_str):
    """Old rounding: minute-only values pass through; otherwise bucket to
    0-14m -> Nh, 15-44m -> N.5h, 45-59m -> N+1h."""
    if not time_str or time_str == "N/A":
        return None
    if time_str.endswith("m") and "h" not in time_str:
        return time_str
    hours, minutes = parse_time_to_hours(time_str)
    hours = int(hours)
    if minutes <= 14:
        return f"{hours}h"
    elif minutes <= 44:
        return f"{hours}.5h"
    else:
        return f"{hours + 1}h"


def fmt_main_time(sec):
    """Category time `t`: old pipeline computed the average of the table's
    Average+Median strings, then round_time. The site's comp_*/invested_*
    value IS that average (verified: comp_main == (avg+med)/2 exactly), so
    we format it the same way: .1f hours -> round_time."""
    minutes = sec / 60.0
    hours = minutes / 60.0
    if hours >= 1:
        s = f"{int(hours)}h" if hours == int(hours) else f"{hours:.1f}h"
    else:
        s = f"{int(minutes)}m"
    return round_time(s)


def fmt_sec_bucket(sec):
    """r/l/min/max: old code applied round_time to a minute-rounded table
    string; equivalent direct-from-seconds bucketing."""
    total_min = sec / 60.0
    if total_min < 60:
        m = int(round(total_min))
        return "1h" if m >= 60 else f"{m}m"
    hours = int(total_min // 60)
    minutes = total_min - hours * 60
    if minutes <= 14:
        return f"{hours}h"
    if minutes <= 44:
        return f"{hours}.5h"
    return f"{hours + 1}h"


def _num(entry, key):
    v = entry.get(key)
    if isinstance(v, (int, float)) and v > 0:
        return float(v)
    return 0.0


def multiplayer_table_present(html):
    """coop/vs are included only when the site itself shows a Multi-Player
    section (HL2 has invested_co data but no table -> stays out)."""
    if not html:
        return False
    return ("Multi-Player" in html
            or ("Co-Op" in html and "Competitive" in html))


STORE_PATTERNS = (
    ("steam", r"https?://store\.steampowered\.com/[^\"'<>\s]+"),
    ("gog", r"https?://(?:www\.)?gog\.com/(?:[a-z]{2}/)?game/[^\"'<>\s]+"),
    ("humble", r"https?://(?:www\.)?humblebundle\.com/[^\"'<>\s]+"),
    ("itch", r"https?://(?:[^\"'<>\s]+\.)?itch\.io/[^\"'<>\s]+"),
    ("epic", r"https?://(?:[^\"'<>\s]+\.)?epicgames\.com/(?:store|product)[^\"'<>\s]*"),
)


def extract_stores(html):
    """First store link per store from the page HTML (conservative set)."""
    if not html:
        return None
    links = {}
    for name, pat in STORE_PATTERNS:
        m = re.search(pat, html)
        if not m:
            continue
        url = m.group(0).rstrip("'\"),>")
        if name == "gog" and "adtraction" in url:
            um = re.search(r"url=([^&]+)", url)
            if um:
                url = urllib.parse.unquote(um.group(1))
        links[name] = url
    return links or None


SP_CATEGORIES = (
    ("ms", "comp_main", "comp_main_count", "comp_main_l", "comp_main_h"),
    ("mpe", "comp_plus", "comp_plus_count", "comp_plus_l", "comp_plus_h"),
    ("comp", "comp_100", "comp_100_count", "comp_100_l", "comp_100_h"),
)
MP_CATEGORIES = (
    ("coop", "invested_co", "invested_co_count", "invested_co_l", "invested_co_h"),
    ("vs", "invested_mp", "invested_mp_count", "invested_mp_l", "invested_mp_h"),
)


def entry_has_playtime_data(entry):
    """True when the game-page entry carries at least one positive playtime
    value (single- or multi-player). An entry with a valid game_id but zero
    stats everywhere is a degraded/stub page — it must never reach the
    output (incident 2026-12-11: the GitHub overnight run produced an
    id-only {"hltb_id": "31590"} record for Overwatch)."""
    if not isinstance(entry, dict):
        return False
    return any(_num(entry, v_key) > 0
               for _o, v_key, _c, _l, _h in SP_CATEGORIES + MP_CATEGORIES)


def hltb_has_data(h):
    """True when a built hltb dict carries at least one real category
    (dict value). The N/A shape ({"ms": "N/A", ...}) and an id-only dict
    ({"hltb_id": "..."}) are both False."""
    if not isinstance(h, dict):
        return False
    return any(isinstance(h.get(k), dict)
               for k in ("ms", "mpe", "comp", "coop", "vs"))


def build_hltb(entry, html, gid):
    """Assemble the hltb dict (old format) from a game-page entry.
    Never writes a category with no positive time value."""
    h = {}
    for out_key, v_key, c_key, l_key, hi_key in SP_CATEGORIES:
        v = _num(entry, v_key)
        if v <= 0:
            continue
        d = {"t": fmt_main_time(v)}
        c = _num(entry, c_key)
        if c > 0:
            d["p"] = int(c)
        lo = _num(entry, l_key)
        hi = _num(entry, hi_key)
        if lo > 0:
            d["r"] = fmt_sec_bucket(lo)
        if hi > 0:
            d["l"] = fmt_sec_bucket(hi)
        h[out_key] = d
    if multiplayer_table_present(html):
        for out_key, v_key, c_key, l_key, hi_key in MP_CATEGORIES:
            v = _num(entry, v_key)
            c = _num(entry, c_key)
            if v <= 0 or c <= 0:
                continue
            d = {"t": fmt_main_time(v)}
            d["p"] = int(c)
            lo = _num(entry, l_key)
            hi = _num(entry, hi_key)
            if lo > 0:
                d["min"] = fmt_sec_bucket(lo)
            if hi > 0:
                d["max"] = fmt_sec_bucket(hi)
            h[out_key] = d
    stores = extract_stores(html)
    if stores:
        h["stores"] = stores
    h["hltb_id"] = str(gid)
    return h
def make_candidate(item):
    return {"item": item,
            "gid": item.get("game_id"),
            "name": item.get("game_name") or "",
            "year": year_from_date(item.get("release_world")),
            "score": 0.0,
            "pop": item_popularity(item)}


def find_match(http, site_title, site_year, cands, existing_id=None):
    """Walk selection tiers; each candidate is confirmed on its game page
    (regional-date year gate). Returns (entry, html, gid, tier) or None."""
    tiers = select_tiers(cands, site_title, site_year)
    for tier_name, tier_items in tiers:
        limit = 3 if tier_name in ("A", "C") else 2
        for c in tier_items[:limit]:
            if not c["gid"]:
                continue
            entry, html = fetch_game_page(http, c["gid"])
            if not entry:
                debug(f"tier {tier_name}: gid {c['gid']} page unusable")
                continue
            yrs = regional_years(entry)
            if not yrs and not entry_has_playtime_data(entry):
                debug(f"tier {tier_name}: gid {c['gid']} page is EMPTY "
                      f"(no dates, no stats) — rejected")
                continue
            if yrs:
                if not year_gate_ok(entry, site_year):
                    debug(f"tier {tier_name}: gid {c['gid']} regional dates "
                          f"{yrs} vs site year {site_year} — rejected")
                    continue
            elif tier_name != "A":
                debug(f"tier {tier_name}: gid {c['gid']} has no release "
                      f"dates — rejected")
                continue
            return entry, html, c["gid"], tier_name
    if existing_id:
        try:
            gid = int(existing_id)
        except (TypeError, ValueError):
            gid = None
        if gid:
            entry, html = fetch_game_page(http, gid)
            if entry and not regional_years(entry) \
                    and not entry_has_playtime_data(entry):
                debug(f"tier D: existing id {gid} page is EMPTY — rejected")
                entry = None
            if entry:
                probe = {"game_name": entry.get("game_name"),
                         "game_alias": entry.get("game_alias")}
                sc = name_score(site_title, probe)
                yrs = regional_years(entry)
                year_ok = (site_year is None or not yrs
                           or any(abs(y - site_year) <= YEAR_LOOSE
                                  for y in yrs))
                debug(f"tier D: existing id {gid} score={sc:.2f} "
                      f"years={yrs} year_ok={year_ok}")
                if sc >= 0.85 and year_ok:
                    return entry, html, gid, "D"
    return None


def search_candidates(http, site_title, site_year):
    """Run the query variants; merge unique candidates by game_id.
    Stops early once a strong tier-A candidate exists.
    Returns (cands list, queries used)."""
    if http.search_blocked:
        debug("search API blocked — skipping queries (tier D only)")
        return [], []
    cands = {}
    queries_used = []
    for qi, terms in enumerate(build_queries(site_title)):
        if http.search_blocked:
            debug("search API blocked mid-query — stopping queries")
            break
        items = http.search(terms, page=1)
        queries_used.append(terms)
        debug(f"query {terms} -> {len(items)} items")
        for it in items:
            gid = it.get("game_id")
            if gid is None or gid in cands:
                continue
            c = make_candidate(it)
            c["score"] = name_score(site_title, it)
            cands[gid] = c
        if qi == 0 and len(items) >= PAGE_SIZE:
            items2 = http.search(terms, page=2)
            debug(f"query {terms} page2 -> {len(items2)} items")
            for it in items2:
                gid = it.get("game_id")
                if gid is None or gid in cands:
                    continue
                c = make_candidate(it)
                c["score"] = name_score(site_title, it)
                cands[gid] = c
        tiers = select_tiers(list(cands.values()), site_title, site_year)
        if tiers and tiers[0][0] == "A" and tiers[0][1][0]["score"] >= 0.85:
            debug("early exit: strong tier-A candidate found")
            break
    return list(cands.values()), queries_used


def today_str():
    """ISO date (YYYY-MM-DD) stamped on every progress record."""
    return datetime.now().date().isoformat()


def is_stale(date_str):
    """True when an "ok" record must be re-verified: missing/invalid date,
    or older than RETRY_AFTER_DAYS. RETRY_AFTER_DAYS <= 0 disables the
    age check (records never go stale)."""
    if RETRY_AFTER_DAYS <= 0:
        return False
    if not isinstance(date_str, str) or not date_str:
        return True
    try:
        d = datetime.strptime(date_str, "%Y-%m-%d").date()
    except ValueError:
        return True
    return (datetime.now().date() - d).days > RETRY_AFTER_DAYS


def progress_key(game):
    return f"{game.get('title')}|{game.get('year')}"


def load_progress():
    if not os.path.exists(PROGRESS_FILE):
        return {}
    try:
        with open(PROGRESS_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        done = data.get("done", {})
        log(f"Resume: {len(done)} games already in {PROGRESS_FILE}")
        return done
    except (json.JSONDecodeError, OSError) as e:
        log(f"WARNING: unreadable {PROGRESS_FILE} ({e}); starting fresh")
        return {}


def save_progress(done, chunk_index, chunk_size):
    """Atomic write: tmp file + os.replace, so a crash never corrupts it."""
    data = {"version": 2, "chunk_index": chunk_index,
            "chunk_size": chunk_size,
            "updated": datetime.now().isoformat(timespec="seconds"),
            "done": done}
    tmp = PROGRESS_FILE + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False)
        os.replace(tmp, PROGRESS_FILE)
    except OSError as e:
        log(f"WARNING: could not write {PROGRESS_FILE}: {e}")


def locate_games_list(content):
    start = content.find("const gamesList = [")
    if start == -1:
        raise ValueError("'const gamesList = [' not found in HTML")
    depth = 0
    end = start
    for i, ch in enumerate(content[start:], start):
        if ch == "[":
            depth += 1
        elif ch == "]":
            depth -= 1
            if depth == 0:
                end = i + 1
                break
    if depth != 0:
        raise ValueError("unterminated gamesList array")
    return start, end


def extract_games_list(html_file):
    with open(html_file, "r", encoding="utf-8") as f:
        content = f.read()
    start, end = locate_games_list(content)
    games_json = content[start:end].replace("const gamesList = ", "", 1)
    games = json.loads(games_json)
    log(f"Extracted {len(games)} games from {html_file}")
    return games


def update_html_with_hltb(html_file, games):
    with open(html_file, "r", encoding="utf-8") as f:
        content = f.read()
    start, end = locate_games_list(content)
    lines = [f"    {json.dumps(g, separators=(',', ':'), ensure_ascii=False)}"
             for g in games]
    new_list = "[\n" + ",\n".join(lines) + "\n]"
    new_content = content[:start] + f"const gamesList = {new_list}" + content[end:]
    tmp = html_file + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(new_content)
    os.replace(tmp, html_file)
    log(f"HTML updated: {html_file}")
    return True


NA_HLTB = {"ms": "N/A", "mpe": "N/A", "comp": "N/A"}


def process_game(http, game, done):
    """Returns the hltb dict for one game (recorded in `done`)."""
    title = game.get("title") or ""
    year = game.get("year")
    if isinstance(year, str) and year.isdigit():
        year = int(year)
    elif not isinstance(year, int):
        year = None
    existing = game.get("hltb")
    existing_id = existing.get("hltb_id") if isinstance(existing, dict) else None

    cands, queries_used = search_candidates(http, title, year)
    result = find_match(http, title, year, cands, existing_id)
    if result:
        entry, html, gid, tier = result
        hltb = build_hltb(entry, html, gid)
        if not hltb_has_data(hltb):
            log(f"  EMPTY game/{gid} for {title!r} ({year}) — no stats on "
                f"the page; N/A (retried next run)")
            done[progress_key(game)] = {"status": "error", "gid": gid,
                                        "tier": tier,
                                        "reason": "empty_page",
                                        "date": today_str()}
            return dict(NA_HLTB)
        log(f"  OK [{tier}] {title!r} ({year}) -> game/{gid} "
            f"{entry.get('game_name')!r} dates={regional_years(entry)}")
        done[progress_key(game)] = {"status": "ok", "gid": gid, "tier": tier,
                                    "hltb": hltb, "date": today_str()}
        return hltb
    blocked = http.search_blocked
    reason = "check_failed" if blocked else "no_match"
    prev = done.get(progress_key(game))
    if (isinstance(prev, dict) and prev.get("status") == "ok"
            and hltb_has_data(prev.get("hltb"))):
        kept = prev["hltb"]
        log(f"  KEEP {title!r} ({year}) — no verified match this run "
            f"(reason: {reason}); keeping previous data (dated "
            f"{prev.get('date')})")
        done[progress_key(game)] = {"status": "ok",
                                    "gid": prev.get("gid"),
                                    "tier": prev.get("tier"),
                                    "hltb": kept,
                                    "date": prev.get("date"),
                                    "reason": reason}
        return dict(kept)
    note = " (search BLOCKED — retry next run)" if blocked else ""
    log(f"  N/A  {title!r} ({year}) — no verified match, reason: {reason} "
        f"(candidates: {len(cands)}, queries: {len(queries_used)}){note}")
    if blocked:
        done[progress_key(game)] = {"status": "error", "gid": None,
                                    "tier": None, "reason": reason,
                                    "date": today_str()}
    else:
        done[progress_key(game)] = {"status": "na", "gid": None,
                                    "tier": None, "reason": reason,
                                    "date": today_str()}
    return dict(NA_HLTB)


def main():
    log("HLTB worker v2 (stdlib, JSON API) starting")
    log(f"index={GAMES_LIST_FILE} chunk={CHUNK_INDEX} size={CHUNK_SIZE} "
        f"delay={DELAY_MIN}-{DELAY_MAX}s "
        f"pause={PAUSE_PROB:.0%} chance {PAUSE_MIN:.0f}-{PAUSE_MAX:.0f}s "
        f"progress={PROGRESS_FILE}")

    if not os.path.exists(GAMES_LIST_FILE):
        log(f"FATAL: {GAMES_LIST_FILE} not found")
        return 1

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    try:
        all_games = extract_games_list(GAMES_LIST_FILE)
    except (ValueError, json.JSONDecodeError, OSError) as e:
        log(f"FATAL: cannot parse gamesList: {e}")
        return 1

    start_index = CHUNK_INDEX * CHUNK_SIZE
    total = len(all_games)
    if start_index >= total:
        log(f"Chunk {CHUNK_INDEX} is out of bounds ({total} games); nothing "
            f"to do")
        return 0
    chunk = all_games[start_index:start_index + CHUNK_SIZE]
    log(f"Chunk {CHUNK_INDEX}: games {start_index + 1}-{start_index + len(chunk)}"
        f" of {total}")

    done = load_progress()
    http = Http()
    aborted = False
    t0 = time.time()

    for i, game in enumerate(chunk):
        key = progress_key(game)
        log(f"[{start_index + i + 1}/{total}] {game.get('title')!r} "
            f"({game.get('year')})")
        rec = done.get(key)
        if rec and rec.get("status") == "ok":
            if not hltb_has_data(rec.get("hltb")):
                log("  (previous record has no data — reprocessing)")
                rec = None
            elif is_stale(rec.get("date")):
                log(f"  (record dated {rec.get('date')} older than "
                    f"{RETRY_AFTER_DAYS:.0f} days — reprocessing)")
                rec = None
        elif rec and rec.get("status") == "na":
            rec = None
        if rec and rec.get("status") == "ok":
            game["hltb"] = rec["hltb"]
            log("  (resumed from progress)")
            continue
        try:
            game["hltb"] = process_game(http, game, done)
        except BlockedError as e:
            log(f"ABORT: {e} — progress kept in {PROGRESS_FILE}")
            aborted = True
            break
        except Exception as e:
            log(f"  ERROR on {game.get('title')!r}: {e} — marking for retry")
            done[key] = {"status": "error", "reason": "exception",
                         "date": today_str()}
        save_progress(done, CHUNK_INDEX, CHUNK_SIZE)
        if (i + 1) % 25 == 0:
            rate = (i + 1) / max(time.time() - t0, 1) * 60
            log(f"  progress {i + 1}/{len(chunk)} ({rate:.1f} games/min)")

    if aborted:
        save_progress(done, CHUNK_INDEX, CHUNK_SIZE)
        return 2

    if http.search_blocked:
        retryable = sum(1 for g in chunk
                        if done.get(progress_key(g), {}).get("status")
                        == "error")
        log(f"NOTE: search API was blocked this run — {retryable} game(s) "
            f"in this chunk marked 'error' for retry on the next run; the "
            f"rest were rescued via tier D (game pages)")

    with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
        for i, game in enumerate(chunk):
            if i > 0:
                f.write("\n")
            json.dump(game, f, separators=(",", ":"), ensure_ascii=False)
    ok = sum(1 for g in chunk if hltb_has_data(g.get("hltb")))
    log(f"Saved {OUTPUT_FILE}: {ok}/{len(chunk)} games with HLTB data")

    updated = 0
    for i, game in enumerate(chunk):
        gi = start_index + i
        if gi < len(all_games) and "hltb" in game:
            all_games[gi]["hltb"] = game["hltb"]
            updated += 1
    try:
        update_html_with_hltb(GAMES_LIST_FILE, all_games)
    except OSError as e:
        log(f"FATAL: cannot rewrite HTML: {e}")
        return 1
    log(f"Done: {updated} games updated in positions "
        f"{start_index + 1}-{start_index + len(chunk)}; "
        f"{time.time() - t0:.0f}s elapsed")
    return 0


def selftest():
    failures = []

    def check(name, cond):
        if cond:
            print(f"  ok   {name}")
        else:
            print(f"  FAIL {name}")
            failures.append(name)

    print("selftest: normalization")
    check("diacritics", normalize_title("Pokémon Red/Blue/Yellow")
          == "pokemon red blue yellow")
    check("ampersand", normalize_title("Sonic 3 & Knuckles")
          == "sonic 3 and knuckles")
    check("punctuation", normalize_title("Ultima I: The First Age!")
          == "ultima i the first age")
    check("roman last", roman_convert("the witcher iii wild hunt")
          == "the witcher 3 wild hunt")
    check("roman guard", roman_convert("where i go") == "where i go")
    check("roman multi", roman_convert("dune ii battle") == "dune 2 battle")

    print("selftest: jaro-winkler")
    check("exact", jaro_winkler("doom", "doom") == 1.0)
    check("prefix high", jaro_winkler(
        "the walking dead",
        "the walking dead a telltale games series") > 0.8)
    check("different below tier-A threshold",
          jaro_winkler("tetris", "Overwatch") < 0.72)

    print("selftest: time formatting (old-worker parity)")
    check("t hours", fmt_main_time(46357) == "13h")
    check("t minutes", fmt_main_time(1115) == "18m")
    check("t half", fmt_main_time(9 * 3600 + 30 * 60) == "9.5h")
    check("r bucket", fmt_sec_bucket(32179) == "9h")
    check("l bucket", fmt_sec_bucket(15858) == "4.5h")
    check("min bucket", fmt_sec_bucket(4266118) == "1185h")
    check("max bucket", fmt_sec_bucket(30184363) == "8384.5h")
    check("round_time pass", round_time("59m") == "59m")

    print("selftest: year parsing (search API gives plain int years)")
    check("int year", year_from_date(2012) == 2012)
    check("str year", year_from_date("1994") == 1994)
    check("iso date", year_from_date("2012-04-24") == 2012)
    check("iso zero month", year_from_date("1984-00-00") == 1984)
    check("zero year", year_from_date("0000-00-00") is None)
    check("zero int", year_from_date(0) is None)
    check("none", year_from_date(None) is None)

    print("selftest: year gate (regional dates)")
    entry = {"release_world": "2012-04-24", "release_na": "2012-04-24",
             "release_eu": "0000-00-00", "release_jp": "2013-03-21"}
    check("any regional match", year_gate_ok(entry, 2013))
    check("no match", not year_gate_ok(entry, 2020))
    check("unknown site year", year_gate_ok(entry, None))
    check("no dates", not year_gate_ok(
        {"release_world": "0000-00-00"}, 1999))

    print("selftest: tier selection (user ground-truth cases)")
    def mk(gid, name, alias, year, score):
        return {"item": {}, "gid": gid, "name": name, "year": year,
                "score": score, "pop": 100}
    cands = [mk(66845, "The Walking Dead", "The Walking Dead Arcade", 2017, 1.0),
             mk(10250, "The Walking Dead - A Telltale Games Series", "", 2012, 0.88),
             mk(15343, "The Walking Dead: Season 2", "", 2013, 0.93),
             mk(10252, "The Walking Dead: 400 Days", "", 2013, 0.93)]
    tiers = select_tiers(cands, "The Walking Dead", 2012)
    check("TWD exact year beats spin-offs", tiers and tiers[0][0] == "A"
          and tiers[0][1][0]["gid"] == 10250)
    cands = [mk(2681, "Donkey Kong", "Classic NES Series: Donkey Kong", 1981, 1.0),
             mk(2682, "Donkey Kong", "", 1994, 1.0)]
    tiers = select_tiers(cands, "Donkey Kong", 1994)
    check("DK year picks 2682", tiers and tiers[0][1][0]["gid"] == 2682)
    cands = [mk(94137, "Overwatch", "", 2023, 1.0),
             mk(31590, "Overwatch", "", 2016, 1.0)]
    tiers = select_tiers(cands, "Overwatch", 2016)
    check("OW year picks 31590", tiers and tiers[0][1][0]["gid"] == 31590)
    cands = [mk(55100, "Tetris", "", 1984, 1.0),
             mk(120370, "Tetris", "", 1988, 1.0),
             mk(9715, "Tetris", "", 1989, 1.0)]
    tiers = select_tiers(cands, "Tetris", 1985)
    check("Tetris picks year-off exact match", tiers and tiers[0][0] == "A"
          and tiers[0][1][0]["gid"] == 55100)
    cands = [mk(1, "Some Game", "", None, 0.5), mk(2, "Some Game", "", None, 0.95)]
    tiers = select_tiers(cands, "Some Game", None)
    check("year unknown -> B", tiers and tiers[0][0] == "B"
          and tiers[0][1][0]["gid"] == 2)

    print("selftest: build_hltb")
    entry = {"game_id": 2681, "game_name": "Donkey Kong",
             "comp_main": 1115, "comp_main_count": 312,
             "comp_main_l": 603, "comp_main_h": 15858,
             "comp_plus": 0, "comp_plus_count": 0,
             "comp_100": 5147, "comp_100_count": 85,
             "comp_100_l": 2220, "comp_100_h": 28800,
             "invested_co": 1000, "invested_co_count": 3,
             "release_world": "1981-07-09"}
    html = "<html>no multi player table</html>"
    h = build_hltb(entry, html, 2681)
    check("ms built", h.get("ms", {}).get("t") == "18m"
          and h["ms"].get("p") == 312 and h["ms"].get("r") == "10m"
          and h["ms"].get("l") == "4.5h")
    check("mpe skipped (zero)", "mpe" not in h)
    check("comp built", h.get("comp", {}).get("t") == "1.5h")
    check("coop skipped (no table)", "coop" not in h)
    check("id string", h.get("hltb_id") == "2681")
    html2 = "<html>Multi-Player Co-Op Competitive</html>"
    h2 = build_hltb(entry, html2, 2681)
    check("coop gated by table+count", "coop" in h2)

    print("selftest: empty-page guards (incident 2026-12-11)")
    check("id-only dict has no data",
          not hltb_has_data({"hltb_id": "31590"}))
    check("NA shape has no data", not hltb_has_data(dict(NA_HLTB)))
    check("real categories count as data",
          hltb_has_data({"ms": {"t": "9h"}, "hltb_id": "1"}))
    check("empty entry builds id-only dict",
          build_hltb({}, "", 31590) == {"hltb_id": "31590"})
    check("entry with stats detected",
          entry_has_playtime_data({"comp_main": 3600}))
    check("zero/None entry rejected",
          not entry_has_playtime_data(
              {"comp_main": 0, "comp_plus": None, "comp_100": 0}))
    check("mp-only entry detected",
          entry_has_playtime_data({"invested_mp": 60}))

    print("selftest: queries")
    qs = build_queries("Ultima / Ultima I: The First Age of Darkness")
    check("full title first", len(qs) >= 2 and qs[0][0] == "ultima"
          and "darkness" in qs[0])
    check("short part query", ["ultima"] in qs)
    qs2 = build_queries("Sonic the Hedgehog 3 (& Knuckles)")
    check("paren stripped variant", any(
        "knuckles" not in q for q in qs2))
    check("query cap", len(build_queries(
        "A / B / C / D / E / F: G H I J K L M N O")) <= 3)

    print("selftest: 403 degradation (incident 2026-12-11)")
    check("delay defaults locked 5-9s", DELAY_MIN == 5.0 and DELAY_MAX == 9.0)
    check("pause window sane", 0.0 <= PAUSE_PROB <= 1.0
          and 0 < PAUSE_MIN <= PAUSE_MAX)
    h = Http()
    check("fresh: no block", not h.search_blocked and h.search_403 == 0)
    h._throttle = lambda: None
    def stub_init_ok():
        h.token = "tok"
        return "tok"
    h.init_token = stub_init_ok
    opens = {"n": 0}
    def stub_open_403(url, data=None, headers=None, method=None):
        opens["n"] += 1
        return 403, ""
    h._open = stub_open_403
    for _ in range(3):
        h.search(["doom"])
    check("403 storm -> degraded, not aborted", h.search_blocked)
    check("storm capped at MAX_CONSECUTIVE_403 requests",
          opens["n"] == MAX_CONSECUTIVE_403)
    check("blocked search is a no-op", h.search(["doom"]) == []
          and opens["n"] == MAX_CONSECUTIVE_403)
    h2 = Http()
    h2._throttle = lambda: None
    def stub_init2():
        h2.token = "tok"
        return "tok"
    h2.init_token = stub_init2
    seq = {"n": 0}
    def stub_open_mix(url, data=None, headers=None, method=None):
        seq["n"] += 1
        if seq["n"] <= 2:
            return 403, ""
        return 200, json.dumps({"data": []})
    h2._open = stub_open_mix
    h2.search(["doom"])
    r = h2.search(["doom"])
    check("200 after 403s resets counter",
          r == [] and not h2.search_blocked and h2.search_403 == 0)
    gb = {"title": "Obscure Game", "year": 2001}
    hb = Http()
    hb._throttle = lambda: None
    hb.search_blocked = True
    done_b = {}
    rb = process_game(hb, gb, done_b)
    check("blocked no-id -> N/A shape", rb == dict(NA_HLTB))
    check("blocked no-id -> error (retryable)",
          done_b.get(progress_key(gb), {}).get("status") == "error")
    hn = Http()
    hn._throttle = lambda: None
    def stub_init3():
        hn.token = "tok"
        return "tok"
    hn.init_token = stub_init3
    hn._open = lambda url, data=None, headers=None, method=None: (
        200, json.dumps({"data": []}))
    done_n = {}
    gn = {"title": "Obscure Game", "year": 2001}
    rn = process_game(hn, gn, done_n)
    check("clean no-match -> na (permanent)",
          rn == dict(NA_HLTB)
          and done_n.get(progress_key(gn), {}).get("status") == "na")
    hd = Http()
    hd._throttle = lambda: None
    hd.search_blocked = True
    entry_d = {"game_id": 999, "game_name": "Doom II",
               "release_world": "1994-09-30", "comp_main": 3600}
    saved_fetch = globals()["fetch_game_page"]
    try:
        globals()["fetch_game_page"] = lambda http, gid: (
            dict(entry_d), "<html>x</html>")
        res = find_match(hd, "Doom II", 1994, [], existing_id="999")
        check("tier D verifies matching id",
              res is not None and res[2] == 999 and res[3] == "D")
        bad = find_match(hd, "Tetris", 1985, [], existing_id="999")
        check("tier D rejects wrong id", bad is None)
        globals()["fetch_game_page"] = lambda http, gid: (
            {"game_id": 1, "game_name": "Doom II"}, "<html>x</html>")
        empty = find_match(hd, "Doom II", None, [], existing_id="1")
        check("tier D rejects empty page", empty is None)
    finally:
        globals()["fetch_game_page"] = saved_fetch

    print("selftest: progress cache (TTL / reasons / keep-old-data)")
    check("fresh record not stale", not is_stale(today_str()))
    check("old record stale", is_stale("2020-01-01"))
    check("missing date -> stale", is_stale(None))
    check("garbage date -> stale", is_stale("not-a-date"))
    check("TTL default 180", RETRY_AFTER_DAYS == 180)

    def stub_http_no_match(h):
        h._throttle = lambda: None
        def init():
            h.token = "tok"
            return "tok"
        h.init_token = init
        h._open = lambda url, data=None, headers=None, method=None: (
            200, json.dumps({"data": []}))

    old_data = {"ms": {"t": "9h"}, "hltb_id": "42"}
    hk = Http()
    stub_http_no_match(hk)
    done_k = {"Keep Game|2001": {"status": "ok", "gid": 42, "tier": "A",
                                 "hltb": dict(old_data),
                                 "date": "2020-01-01"}}
    rk = process_game(hk, {"title": "Keep Game", "year": 2001}, done_k)
    rec_k = done_k["Keep Game|2001"]
    check("no-match keeps old data", rk == old_data
          and rec_k["status"] == "ok" and rec_k["date"] == "2020-01-01"
          and rec_k["reason"] == "no_match")
    check("marks never leak into output", set(rk) == {"ms", "hltb_id"})
    hb2 = Http()
    hb2._throttle = lambda: None
    hb2.search_blocked = True
    done_h = {"Keep Game|2001": {"status": "ok", "gid": 42, "tier": "A",
                                 "hltb": dict(old_data),
                                 "date": "2020-01-01"}}
    rh = process_game(hb2, {"title": "Keep Game", "year": 2001}, done_h)
    check("blocked keeps old data", rh == old_data
          and done_h["Keep Game|2001"]["reason"] == "check_failed")
    hn2 = Http()
    stub_http_no_match(hn2)
    done_n2 = {}
    rn2 = process_game(hn2, {"title": "Fresh Game", "year": 2002}, done_n2)
    rec_n2 = done_n2["Fresh Game|2002"]
    check("no old data -> na + reason", rn2 == dict(NA_HLTB)
          and rec_n2["status"] == "na" and rec_n2["reason"] == "no_match"
          and rec_n2["date"] == today_str())
    hb3 = Http()
    hb3._throttle = lambda: None
    hb3.search_blocked = True
    done_b3 = {}
    rb3 = process_game(hb3, {"title": "Fresh Game", "year": 2002}, done_b3)
    check("blocked no old data -> error + reason", rb3 == dict(NA_HLTB)
          and done_b3["Fresh Game|2002"]["status"] == "error"
          and done_b3["Fresh Game|2002"]["reason"] == "check_failed")
    he = Http()
    stub_http_no_match(he)
    he._open = lambda url, data=None, headers=None, method=None: (
        200, json.dumps({"data": [
            {"game_id": 77, "game_name": "Empty Game",
             "release_world": 2003}]}))
    done_e = {}
    saved_fetch2 = globals()["fetch_game_page"]
    try:
        globals()["fetch_game_page"] = lambda http, gid: (
            {"game_id": 77, "game_name": "Empty Game",
             "release_world": "2003-05-01"}, "<html>x</html>")
        re_ = process_game(he, {"title": "Empty Game", "year": 2003},
                           done_e)
    finally:
        globals()["fetch_game_page"] = saved_fetch2
    rec_e = done_e.get("Empty Game|2003", {})
    check("empty page -> N/A + reason empty_page",
          re_ == dict(NA_HLTB) and rec_e.get("status") == "error"
          and rec_e.get("reason") == "empty_page"
          and rec_e.get("gid") == 77)

    print()
    if failures:
        print(f"SELFTEST FAILED: {len(failures)} — {failures}")
        return 1
    print("SELFTEST PASSED")
    return 0


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        sys.exit(selftest())
    try:
        sys.exit(main())
    except Exception as e:
        import traceback
        traceback.print_exc()
        log(f"CRITICAL: {e}")
        sys.exit(1)
