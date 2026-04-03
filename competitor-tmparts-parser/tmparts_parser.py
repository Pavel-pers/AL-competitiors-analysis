#!/usr/bin/env python3
"""TMParts.ru price parser.

Searches tmparts.ru by OEM numbers from CSV, filters offers by normalized OEM match,
saves best-price results to SQLite. Supports proxies, multi-threading, resume.
"""

import argparse
import csv
import logging
import os
import queue
import random
import re
import sqlite3
import sys
import time
import threading
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import requests
from bs4 import BeautifulSoup
from dotenv import dotenv_values

# ═══════════════════════════════════════════════════════════════
# Configuration
# ═══════════════════════════════════════════════════════════════

BASE_DIR = Path(__file__).parent
BASE_URL = "https://tmparts.ru"
CSV_PATH = BASE_DIR / "input" / "TiguarAnalogies.brendtable.csv"
DB_PATH = BASE_DIR / "tmparts_tiguar_results.db"
PROXY_CONF = BASE_DIR / "proxy.conf"

# Load .env (keys have hyphens, so use dotenv_values instead of os.getenv)
_env = dotenv_values(BASE_DIR / ".env")
TMPARTS_LOGIN = _env.get("TMPARTS-LOGIN", "")
TMPARTS_PASSWORD = _env.get("TMPARTS-PASSWORD", "")

DELAY = 0.2          # seconds between requests per worker
REQUEST_TIMEOUT = 8   # seconds
NUM_WORKERS = 10

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

# ═══════════════════════════════════════════════════════════════
# Logging
# ═══════════════════════════════════════════════════════════════

def setup_logging() -> logging.Logger:
    logger = logging.getLogger("tmparser")
    logger.setLevel(logging.DEBUG)

    fmt_console = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", datefmt="%H:%M:%S")
    fmt_file = logging.Formatter("%(asctime)s [%(levelname)s] [%(threadName)s] %(message)s")

    ch = logging.StreamHandler(sys.stdout)
    ch.setLevel(logging.INFO)
    ch.setFormatter(fmt_console)
    logger.addHandler(ch)

    fh = logging.FileHandler(BASE_DIR / "tmparts_parser.log", encoding="utf-8")
    fh.setLevel(logging.DEBUG)
    fh.setFormatter(fmt_file)
    logger.addHandler(fh)

    return logger


log = setup_logging()

# ═══════════════════════════════════════════════════════════════
# Data classes
# ═══════════════════════════════════════════════════════════════

class RateLimitError(Exception):
    """Raised when tmparts.ru daily search limit is exceeded."""
    pass


@dataclass
class ParseRequest:
    name: str
    oem: str


@dataclass
class TmpartsOffer:
    brand: str
    article: str
    description: str
    price: float
    quantity: int
    section: str  # Requested / ourAnalogs / vendorAnalogs


@dataclass
class FirstLookOption:
    brand: str
    article: str
    description: str
    url: str  # /Lookup/SecondLook?brand=...&article=...


# ═══════════════════════════════════════════════════════════════
# Proxy
# ═══════════════════════════════════════════════════════════════

@dataclass
class ProxyConfig:
    host: str
    port: str
    user: str
    password: str
    change_ip_url: str

    @property
    def proxy_url(self) -> str:
        return f"http://{self.user}:{self.password}@{self.host}:{self.port}"

    @property
    def proxies(self) -> dict:
        return {"http": self.proxy_url, "https": self.proxy_url}


def parse_proxies(path: Path) -> list[ProxyConfig]:
    result: list[ProxyConfig] = []
    if not path.exists():
        return result
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            m = re.match(r"http://([^:]+):(\d+):([^:]+):([^\[]+)\[([^\]]+)\]", line)
            if m:
                result.append(ProxyConfig(
                    host=m.group(1), port=m.group(2),
                    user=m.group(3), password=m.group(4),
                    change_ip_url=m.group(5),
                ))
    return result


def change_ip(proxy: ProxyConfig) -> bool:
    try:
        resp = requests.get(proxy.change_ip_url, timeout=15)
        log.info(f"IP changed for proxy :{proxy.port} -> {resp.text[:100]}")
        time.sleep(5)
        return True
    except Exception as e:
        log.error(f"Failed to change IP :{proxy.port}: {e}")
        return False


# ═══════════════════════════════════════════════════════════════
# Database (SQLite + WAL)
# ═══════════════════════════════════════════════════════════════

_db_lock = threading.Lock()


def init_db(db_path: Path) -> None:
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS artifacts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            shop_link TEXT NOT NULL,
            oem TEXT NOT NULL,
            price REAL NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS parse_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            oem TEXT NOT NULL,
            input_name TEXT NOT NULL,
            status TEXT NOT NULL,
            error_message TEXT DEFAULT '',
            offers_count INTEGER DEFAULT 0,
            created_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_parse_log_oem ON parse_log(oem);
        CREATE INDEX IF NOT EXISTS idx_artifacts_oem ON artifacts(oem);
    """)
    conn.commit()
    conn.close()


def get_db_conn(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path), timeout=30)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


def get_completed_oems(db_path: Path) -> set[str]:
    conn = get_db_conn(db_path)
    rows = conn.execute(
        "SELECT DISTINCT oem FROM parse_log WHERE status IN ('success', 'not_found')"
    ).fetchall()
    conn.close()
    return {r[0] for r in rows}


def save_result(
    conn: sqlite3.Connection,
    oem: str,
    input_name: str,
    offer: TmpartsOffer | None,
    shop_link: str,
    status: str,
    error_msg: str = "",
    offers_count: int = 0,
) -> None:
    now = datetime.now().isoformat()
    with _db_lock:
        if offer and status == "success":
            conn.execute(
                "INSERT INTO artifacts (name, shop_link, oem, price, updated_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (f"{offer.brand} {offer.article} {offer.description}", shop_link, oem, offer.price, now),
            )
        conn.execute(
            "INSERT INTO parse_log (oem, input_name, status, error_message, offers_count, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (oem, input_name, status, error_msg, offers_count, now),
        )
        conn.commit()


# ═══════════════════════════════════════════════════════════════
# Session management
# ═══════════════════════════════════════════════════════════════

class TmpartsSession:
    def __init__(self, proxy: ProxyConfig | None = None):
        self.session = requests.Session()
        self.proxy = proxy
        if proxy:
            self.session.proxies.update(proxy.proxies)
        self.session.headers.update({
            "User-Agent": USER_AGENT,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
            "Accept-Language": "ru,en-US;q=0.9,en;q=0.8",
        })
        self._logged_in = False

    def login(self) -> bool:
        try:
            # Step 1: get initial cookies (ASP.NET_SessionId + ddos-guard)
            resp = self.session.get(BASE_URL, timeout=REQUEST_TIMEOUT, allow_redirects=True)
            if resp.status_code != 200:
                log.error(f"Main page load failed: {resp.status_code}")
                return False

            time.sleep(1)

            # Step 2: POST /Account/Login
            resp = self.session.post(
                f"{BASE_URL}/Account/Login",
                data={"UserName": TMPARTS_LOGIN, "Password": TMPARTS_PASSWORD},
                allow_redirects=False,
                timeout=REQUEST_TIMEOUT,
            )

            if resp.status_code != 302:
                log.error(f"Login: expected 302, got {resp.status_code}")
                return False

            aspxauth = self.session.cookies.get(".ASPXAUTH")
            if not aspxauth:
                log.error("Login: .ASPXAUTH cookie missing")
                return False

            # Step 3: follow redirect
            loc = resp.headers.get("Location", "/")
            if not loc.startswith("http"):
                loc = f"{BASE_URL}{loc}"
            self.session.get(loc, timeout=REQUEST_TIMEOUT)

            self._logged_in = True
            proxy_tag = f" via :{self.proxy.port}" if self.proxy else ""
            log.info(f"Login OK{proxy_tag}, .ASPXAUTH={aspxauth[:20]}...")
            return True

        except Exception as e:
            log.error(f"Login error: {e}")
            return False

    def relogin(self) -> bool:
        log.warning("Session expired, re-logging in...")
        self.session.cookies.clear()
        return self.login()

    def get(self, url: str, **kwargs) -> requests.Response:
        """GET request. Raises on error so retry logic in caller can handle it."""
        kwargs.setdefault("timeout", REQUEST_TIMEOUT)
        resp = self.session.get(url, **kwargs)
        # Detect session expiry: redirect to login page
        if kwargs.get("allow_redirects", True) and "/Account/Login" in resp.url:
            log.warning(f"Redirected to login page for {url}")
            if self.relogin():
                return self.session.get(url, **kwargs)
            raise ConnectionError("Session expired and re-login failed")
        return resp


# ═══════════════════════════════════════════════════════════════
# Normalization
# ═══════════════════════════════════════════════════════════════

def normalize_oem(oem: str) -> str:
    """Normalize OEM for matching: lowercase, keep only latin letters + digits."""
    return re.sub(r"[^a-z0-9]", "", oem.lower())


def normalize_text_for_oem_match(text: str) -> str:
    """Normalize offer text for OEM substring check: lowercase, only latin + digits."""
    return re.sub(r"[^a-z0-9]", "", text.lower())


def normalize_name_for_words(text: str) -> set[str]:
    """
    Normalize name into word set for overlap comparison.
    - '-' between cyrillic chars → space
    - '-' otherwise → removed
    - Lowercase, split into words (latin/cyrillic/digits)
    """
    # Replace '-' between cyrillic with space
    text = re.sub(r"(?<=[а-яёА-ЯЁ])-(?=[а-яёА-ЯЁ])", " ", text)
    # Remove remaining '-'
    text = text.replace("-", "")
    text = text.lower()
    words = re.findall(r"[a-zа-яё0-9]+", text)
    return {w for w in words if len(w) > 1}


# ═══════════════════════════════════════════════════════════════
# HTML Parsing
# ═══════════════════════════════════════════════════════════════

def parse_price(text: str) -> float:
    """'652,90' → 652.90, '1 178,14' → 1178.14"""
    cleaned = re.sub(r"[^\d,.]", "", text.replace("\xa0", "").replace(" ", ""))
    cleaned = cleaned.replace(",", ".")
    try:
        return float(cleaned)
    except ValueError:
        return 0.0


def parse_firstlook_options(html: str) -> list[FirstLookOption]:
    """Parse disambiguation page (FirstLook 200 OK)."""
    soup = BeautifulSoup(html, "lxml")
    options = []
    for row in soup.select("tr.tissTooltip[data-url]"):
        url = row["data-url"]
        brand_el = row.select_one("strong.blue")
        brand = brand_el.get_text(strip=True) if brand_el else ""
        strongs = row.select("strong")
        article = strongs[1].get_text(strip=True) if len(strongs) > 1 else ""
        description = ""
        for td in row.select("td"):
            if not td.find("strong") and td.get_text(strip=True):
                t = td.get_text(strip=True)
                if t and t != "цены и замены":
                    description = t
                    break
        options.append(FirstLookOption(brand=brand, article=article, description=description, url=url))
    return options


def pick_best_option(options: list[FirstLookOption], hint: str) -> FirstLookOption | None:
    """Pick best disambiguation option by word overlap with hint."""
    if not options:
        return None
    if not hint:
        return options[0]

    hint_words = normalize_name_for_words(hint)
    if not hint_words:
        return options[0]

    best = options[0]
    best_score = 0

    for opt in options:
        opt_text = f"{opt.brand} {opt.article} {opt.description}"
        opt_words = normalize_name_for_words(opt_text)
        score = len(hint_words & opt_words)
        if score > best_score:
            best_score = score
            best = opt

    if best_score == 0:
        log.warning(
            f"Disambiguation: 0 word overlap for hint='{hint[:80]}', "
            f"picked first: {best.brand} {best.article}"
        )

    return best


def parse_results(html: str) -> list[TmpartsOffer]:
    """Parse SecondLook HTML table into list of offers."""
    soup = BeautifulSoup(html, "lxml")
    offers = []
    current_section = ""
    current_brand = ""
    current_article = ""
    current_description = ""

    for row in soup.find_all("tr"):
        section_type = row.get("data-sectiontype")
        if section_type:
            current_section = section_type
            continue

        name_attr = row.get("name", "")
        if name_attr.startswith("proposalsStart_"):
            parts = name_attr.replace("proposalsStart_", "").split("-", 1)
            current_brand = parts[0] if parts else ""
            current_article = parts[1] if len(parts) > 1 else ""
            desc_el = row.select_one(".partnamesc")
            current_description = desc_el.get_text(strip=True) if desc_el else ""

        price_td = row.find("td", attrs={"data-price": True})
        if not price_td:
            continue

        price = parse_price(price_td.get_text(strip=True))
        if price <= 0:
            continue

        qty_td = row.find("td", attrs={"data-quantity": True})
        quantity = int(qty_td["data-quantity"]) if qty_td else 0

        offers.append(TmpartsOffer(
            brand=current_brand,
            article=current_article,
            description=current_description,
            price=price,
            quantity=quantity,
            section=current_section,
        ))

    return offers


# ═══════════════════════════════════════════════════════════════
# Search pipeline
# ═══════════════════════════════════════════════════════════════

def _check_rate_limit(html: str) -> None:
    """Raise RateLimitError if page contains SearchRestriction message."""
    if "SearchRestriction" in html or "превысили максимальное число запросов" in html:
        raise RateLimitError("Daily search limit (6000) exceeded")


def search_tmparts(
    session: TmpartsSession, oem: str, name: str,
) -> tuple[list[TmpartsOffer], str]:
    """
    Search tmparts.ru by OEM.
    Returns (offers_list, shop_link_url).
    Raises RateLimitError if daily limit is exceeded.
    """
    # FirstLook with allow_redirects=False to detect 302 vs 200
    resp = session.get(
        f"{BASE_URL}/Lookup/FirstLook",
        params={"SearchNumber": oem, "laximo_cross": "1"},
        allow_redirects=False,
    )

    if resp.status_code == 302:
        location = resp.headers.get("Location", "")
        # Session expiry check
        if "/Account/Login" in location:
            log.warning(f"Session expired during search for OEM={oem}")
            if session.relogin():
                return search_tmparts(session, oem, name)
            raise ConnectionError("Session expired")

        # Normal redirect → unambiguous article → follow to SecondLook
        if not location:
            return [], ""
        if location.startswith("/"):
            location = f"{BASE_URL}{location}"

        time.sleep(0.2)
        resp2 = session.get(location)
        if resp2.status_code != 200:
            return [], ""
        _check_rate_limit(resp2.text)
        return parse_results(resp2.text), location

    if resp.status_code == 200:
        _check_rate_limit(resp.text)

        # Could be disambiguation page OR direct results
        options = parse_firstlook_options(resp.text)
        if options:
            # Disambiguation → pick best option → SecondLook
            best = pick_best_option(options, hint=name)
            if not best:
                return [], ""

            url = best.url
            if url.startswith("/"):
                url = f"{BASE_URL}{url}"

            time.sleep(0.2)
            resp2 = session.get(url)
            if resp2.status_code != 200:
                return [], ""
            _check_rate_limit(resp2.text)
            return parse_results(resp2.text), url

        # Maybe already a results page (no disambiguation)
        offers = parse_results(resp.text)
        if offers:
            return offers, resp.url
        return [], ""

    log.warning(f"Unexpected status {resp.status_code} for OEM={oem}")
    return [], ""


def filter_offers_by_oem(
    offers: list[TmpartsOffer], oem: str,
) -> tuple[TmpartsOffer | None, bool]:
    """
    Filter offers: keep those whose normalized article contains normalized OEM.
    Returns (best_offer, was_all_filtered_out).
    """
    if not offers:
        return None, False

    norm_oem = normalize_oem(oem)

    matching = []
    for o in offers:
        norm_art = normalize_text_for_oem_match(o.article)
        if norm_oem in norm_art:
            matching.append(o)

    if matching:
        return min(matching, key=lambda o: o.price), False

    # All filtered out — fallback to cheapest overall + warning
    best = min(offers, key=lambda o: o.price)
    log.warning(
        f"OEM={oem}: {len(offers)} offers but none match normalized OEM '{norm_oem}'. "
        f"Fallback: {best.brand} {best.article} ({best.description[:60]})"
    )
    return best, True


# ═══════════════════════════════════════════════════════════════
# Item processing with retry
# ═══════════════════════════════════════════════════════════════

MAX_RETRIES = 2


def process_item(
    session: TmpartsSession,
    item: ParseRequest,
    db_conn: sqlite3.Connection,
) -> str:
    """Process a single OEM. Returns status string."""
    oem, name = item.oem, item.name

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            offers, shop_link = search_tmparts(session, oem, name)

            if not offers:
                save_result(db_conn, oem, name, None, "", "not_found", offers_count=0)
                return "not_found"

            best_offer, was_filtered = filter_offers_by_oem(offers, oem)

            if best_offer:
                link = f"{BASE_URL}/Lookup/SecondLook?brand={best_offer.brand}&article={best_offer.article}"
                save_result(
                    db_conn, oem, name, best_offer, link, "success",
                    offers_count=len(offers),
                )
                return "success_filtered" if was_filtered else "success"

            save_result(db_conn, oem, name, None, shop_link, "not_found", offers_count=len(offers))
            return "not_found"

        except RateLimitError:
            log.error(f"RATE LIMIT HIT on OEM={oem}! Stopping.")
            return "rate_limited"

        except (requests.exceptions.ProxyError, requests.exceptions.ConnectionError) as e:
            log.warning(f"OEM={oem} attempt {attempt}/{MAX_RETRIES} proxy/conn error: {e}")
            if attempt < MAX_RETRIES:
                time.sleep(1)
                continue
            save_result(db_conn, oem, name, None, "", "error", str(e)[:200])
            return "error"

        except requests.exceptions.Timeout as e:
            log.warning(f"OEM={oem} attempt {attempt}/{MAX_RETRIES} timeout")
            if attempt < 2:  # Only 1 retry for timeouts (save time)
                time.sleep(1)
                continue
            save_result(db_conn, oem, name, None, "", "error", "timeout")
            return "error"

        except Exception as e:
            log.error(f"OEM={oem} attempt {attempt}/{MAX_RETRIES}: {e}")
            if attempt < MAX_RETRIES:
                time.sleep(2)
                continue
            save_result(db_conn, oem, name, None, "", "error", str(e)[:200])
            return "error"

    return "error"


# ═══════════════════════════════════════════════════════════════
# Batch processing
# ═══════════════════════════════════════════════════════════════

class BatchStats:
    def __init__(self):
        self.success = 0
        self.not_found = 0
        self.error = 0
        self.filtered_warnings = 0
        self.rate_limited = False
        self.start_time = time.time()
        self._lock = threading.Lock()

    def record(self, status: str) -> None:
        with self._lock:
            if status == "rate_limited":
                self.rate_limited = True
                return
            if status in ("success", "success_filtered"):
                self.success += 1
                if status == "success_filtered":
                    self.filtered_warnings += 1
            elif status == "not_found":
                self.not_found += 1
            else:
                self.error += 1

    @property
    def total(self) -> int:
        return self.success + self.not_found + self.error

    @property
    def rate(self) -> float:
        elapsed = time.time() - self.start_time
        return self.total / elapsed if elapsed > 0 else 0

    def summary(self, batch_total: int = 0) -> str:
        elapsed = time.time() - self.start_time
        return (
            f"{self.total}/{batch_total or self.total} | "
            f"OK:{self.success} NF:{self.not_found} ERR:{self.error} "
            f"FWARN:{self.filtered_warnings} | "
            f"{self.rate:.2f}/s | {elapsed:.0f}s"
        )


def process_batch(
    items: list[ParseRequest],
    sessions: list[TmpartsSession],
    db_path: Path,
    delay: float = DELAY,
) -> BatchStats:
    stats = BatchStats()
    n_workers = min(len(sessions), len(items))
    total_items = len(items)

    # Shared queue — fast workers pick up more items, slow ones don't block
    q: queue.Queue[ParseRequest] = queue.Queue()
    for item in items:
        q.put(item)

    def worker_fn(worker_id: int, sess: TmpartsSession):
        conn = get_db_conn(db_path)
        while True:
            if stats.rate_limited:
                break
            try:
                item = q.get_nowait()
            except queue.Empty:
                break
            status = process_item(sess, item, conn)
            stats.record(status)
            if stats.rate_limited:
                # Drain queue to stop other workers
                while not q.empty():
                    try:
                        q.get_nowait()
                    except queue.Empty:
                        break
                log.error("RATE LIMIT DETECTED — stopping all workers")
                break
            total = stats.total
            if total % 50 == 0 or total == total_items:
                log.info(f"Progress: {stats.summary(total_items)}")
            time.sleep(delay)
        conn.close()

    threads = []
    for i in range(n_workers):
        t = threading.Thread(
            target=worker_fn,
            args=(i, sessions[i]),
            name=f"W-{i}",
            daemon=True,
        )
        threads.append(t)
        t.start()

    for t in threads:
        t.join()

    return stats


# ═══════════════════════════════════════════════════════════════
# CSV reader
# ═══════════════════════════════════════════════════════════════

def read_csv(path: Path) -> list[ParseRequest]:
    items = []
    seen: set[str] = set()
    with open(path, newline="", encoding="utf-8-sig") as f:
        reader = csv.reader(f, delimiter=";")
        next(reader)  # skip header
        for row in reader:
            if len(row) < 2:
                continue
            name, oem = row[0].strip(), row[1].strip()
            if not oem or oem in seen:
                continue
            seen.add(oem)
            items.append(ParseRequest(name=name, oem=oem))
    return items


# ═══════════════════════════════════════════════════════════════
# Session factory
# ═══════════════════════════════════════════════════════════════

def create_and_login_sessions(
    proxies: list[ProxyConfig], num_workers: int, num_direct: int = 0,
) -> list[TmpartsSession]:
    sessions: list[TmpartsSession] = []

    # Create direct (no-proxy) sessions first — faster, more reliable
    for i in range(num_direct):
        s = TmpartsSession(proxy=None)
        if s.login():
            sessions.append(s)
            log.info(f"Direct session {i+1}/{num_direct} ready")
        else:
            log.error(f"Direct session {i+1} login failed")
        time.sleep(2)

    # Fill remaining slots with proxy sessions
    remaining = num_workers - len(sessions)
    if remaining > 0 and proxies:
        for px in proxies[:remaining]:
            s = TmpartsSession(proxy=px)
            if s.login():
                sessions.append(s)
            else:
                log.error(f"Login failed via proxy :{px.port}")
            time.sleep(2)
    elif not sessions:
        # Fallback: at least one direct session
        s = TmpartsSession()
        if s.login():
            sessions.append(s)

    return sessions


# ═══════════════════════════════════════════════════════════════
# Main
# ═══════════════════════════════════════════════════════════════

def main():
    parser = argparse.ArgumentParser(description="TMParts.ru parser")
    parser.add_argument("--test", type=int, default=0, help="Process only N items (for testing)")
    parser.add_argument("--workers", type=int, default=NUM_WORKERS, help="Number of workers")
    parser.add_argument("--direct", type=int, default=5, help="Number of direct (no-proxy) sessions")
    parser.add_argument("--delay", type=float, default=DELAY, help="Delay between requests (sec)")
    parser.add_argument("--batch-size", type=int, default=0, help="Fixed batch size (0=auto-scale)")
    args = parser.parse_args()

    log.info("=" * 60)
    log.info("TMParts Parser")
    log.info(f"Workers: {args.workers}, Delay: {args.delay}s, Test: {args.test or 'full'}")
    log.info("=" * 60)

    # Init DB
    init_db(DB_PATH)

    # Read CSV
    all_items = read_csv(CSV_PATH)
    log.info(f"CSV: {len(all_items)} unique OEMs")

    # Resume: skip already processed
    completed = get_completed_oems(DB_PATH)
    items = [i for i in all_items if i.oem not in completed]
    log.info(f"Already done: {len(completed)}, remaining: {len(items)}")

    if args.test > 0:
        items = items[: args.test]
        log.info(f"Test mode: processing {len(items)} items")

    if not items:
        log.info("Nothing to process!")
        return

    # Shuffle items to distribute slow categories evenly
    random.shuffle(items)
    log.info("Items shuffled for even distribution")

    # Load proxies & create sessions
    proxies = parse_proxies(PROXY_CONF)
    log.info(f"Proxies: {len(proxies)}")

    sessions = create_and_login_sessions(proxies, args.workers, num_direct=args.direct)
    if not sessions:
        log.error("No active sessions, aborting")
        return
    log.info(f"Active sessions: {len(sessions)}")

    # Calculate expected time
    est_rate = len(sessions) / args.delay  # items/sec rough estimate
    est_hours = len(items) / est_rate / 3600 if est_rate > 0 else 0
    log.info(f"Estimated: ~{est_rate:.1f} items/s, ~{est_hours:.1f}h for {len(items)} items")

    # Batch processing
    if args.batch_size > 0:
        batch_size = args.batch_size
    else:
        batch_size = min(100, len(items))  # start small, auto-scale

    global_start = time.time()
    offset = 0
    batch_num = 0

    while offset < len(items):
        batch = items[offset : offset + batch_size]
        batch_num += 1
        log.info(f"\n{'='*50}")
        log.info(f"Batch #{batch_num}: items {offset+1}-{offset+len(batch)} / {len(items)}")

        stats = process_batch(batch, sessions, DB_PATH, delay=args.delay)

        elapsed_total = time.time() - global_start
        done_total = offset + stats.total  # Use actual processed count, not batch end
        overall_rate = done_total / elapsed_total if elapsed_total > 0 else 0
        remaining_est = (len(items) - done_total) / overall_rate / 3600 if overall_rate > 0 else 0

        log.info(
            f"Batch #{batch_num} done: {stats.summary(len(batch))} | "
            f"Overall: {done_total}/{len(items)} ({overall_rate:.2f}/s, ETA {remaining_est:.1f}h)"
        )

        if stats.rate_limited:
            log.error("=" * 60)
            log.error("RATE LIMIT HIT — daily search limit (6000) exceeded.")
            log.error("Waiting for limit reset. Checking every 30 minutes...")
            log.error("=" * 60)

            # Wait loop: check every 30 min if limit is reset
            while True:
                time.sleep(1800)  # 30 minutes
                log.info("Checking if rate limit has reset...")
                test_session = TmpartsSession()
                if not test_session.login():
                    log.warning("Login failed during rate limit check")
                    continue
                try:
                    test_offers, _ = search_tmparts(test_session, "HAB198", "test")
                    if test_offers:
                        log.info(f"Rate limit RESET! Found {len(test_offers)} offers. Resuming...")
                        break
                    log.info("Still rate limited (0 offers). Waiting...")
                except RateLimitError:
                    log.info("Still rate limited. Waiting...")
                except Exception as e:
                    log.warning(f"Check error: {e}")

            # Re-create sessions and continue
            sessions = create_and_login_sessions(proxies, args.workers, num_direct=args.direct)
            if not sessions:
                log.error("No sessions after rate limit reset, aborting")
                return
            # Don't advance offset — re-process the partial batch
            continue

        offset += batch_size

        # Auto-scale batch size
        if args.batch_size == 0 and batch_size < 2000:
            batch_size = min(batch_size * 2, 2000)

    # Final report
    elapsed = time.time() - global_start
    conn = get_db_conn(DB_PATH)
    total_art = conn.execute("SELECT COUNT(*) FROM artifacts").fetchone()[0]
    log_counts = conn.execute(
        "SELECT status, COUNT(*) FROM parse_log GROUP BY status"
    ).fetchall()
    conn.close()

    log.info("=" * 60)
    log.info(f"DONE in {elapsed/3600:.2f}h ({elapsed:.0f}s)")
    log.info(f"Artifacts in DB: {total_art}")
    for status, cnt in log_counts:
        log.info(f"  {status}: {cnt}")
    log.info("=" * 60)


if __name__ == "__main__":
    main()
