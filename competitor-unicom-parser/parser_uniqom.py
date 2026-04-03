#!/usr/bin/env python3
"""
Uniqom.ru price parser.

Parses product prices by OEM article numbers via JSON API.
Login via Playwright (Symfony form), search via POST /search/api/query.
Results stored in SQLite database.
"""

import csv
import json
import logging
import os
import re
import sqlite3
import sys
import threading
import time
import random
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path
from urllib.parse import quote

import requests
from dotenv import load_dotenv

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
BASE_URL = "https://uniqom.ru"
SEARCH_API = f"{BASE_URL}/search/api/query"
DB_PATH = Path(__file__).parent / "uniqom.db"
INPUT_CSV = Path(__file__).parent / "input" / "competitors_anlalysis.csv"
PROXY_CONF = Path(__file__).parent / "proxy.conf"
COOKIES_DIR = Path(__file__).parent / "cookies"
LOG_FILE = Path(__file__).parent / "parser.log"

DEFAULT_DELAY = 0.05
DEFAULT_WORKERS = 19
DEFAULT_BATCH_SIZE = 2000
REQUEST_TIMEOUT = 60
MAX_RETRIES = 3

load_dotenv(Path(__file__).parent / ".env")

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logger = logging.getLogger("uniqom_parser")
logger.setLevel(logging.DEBUG)

fmt = logging.Formatter(
    "%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S"
)

fh = logging.FileHandler(LOG_FILE, encoding="utf-8")
fh.setLevel(logging.DEBUG)
fh.setFormatter(fmt)
logger.addHandler(fh)

ch = logging.StreamHandler(sys.stdout)
ch.setLevel(logging.INFO)
ch.setFormatter(fmt)
logger.addHandler(ch)

# ---------------------------------------------------------------------------
# Thread-local storage for DB connections
# ---------------------------------------------------------------------------
_thread_local = threading.local()


def get_db_conn() -> sqlite3.Connection:
    conn = getattr(_thread_local, "db_conn", None)
    if conn is None:
        conn = sqlite3.connect(str(DB_PATH), timeout=30)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        _thread_local.db_conn = conn
    return conn


# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------
def init_db():
    conn = sqlite3.connect(str(DB_PATH))
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS artifacts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            shop_link TEXT NOT NULL,
            oem TEXT NOT NULL,
            price REAL NOT NULL,
            brand TEXT DEFAULT '',
            article_found TEXT DEFAULT '',
            warehouse TEXT DEFAULT '',
            quantity INTEGER DEFAULT 0,
            is_preorder INTEGER DEFAULT 0,
            updated_at TIMESTAMP NOT NULL
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS parse_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            oem TEXT NOT NULL,
            name TEXT NOT NULL,
            status TEXT NOT NULL,
            error_message TEXT,
            offers_count INTEGER DEFAULT 0,
            search_results_count INTEGER DEFAULT 0,
            filtered_count INTEGER DEFAULT 0,
            created_at TIMESTAMP NOT NULL
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_parse_log_oem ON parse_log(oem)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_parse_log_status ON parse_log(status)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_artifacts_oem ON artifacts(oem)")
    conn.commit()
    conn.close()
    logger.info(f"Database initialized: {DB_PATH}")


def get_completed_oems() -> set:
    conn = sqlite3.connect(str(DB_PATH))
    cursor = conn.execute(
        "SELECT DISTINCT oem FROM parse_log WHERE status IN ('success', 'not_found')"
    )
    oems = {row[0] for row in cursor}
    conn.close()
    return oems


_db_lock = threading.Lock()


def save_artifact(name, oem, shop_link, price, brand="", article_found="",
                  warehouse="", quantity=0, is_preorder=False):
    with _db_lock:
        conn = get_db_conn()
        conn.execute(
            """INSERT INTO artifacts
               (name, shop_link, oem, price, brand, article_found, warehouse, quantity, is_preorder, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (name, shop_link, oem, price, brand, article_found,
             warehouse, quantity, int(is_preorder), datetime.now().isoformat()),
        )
        conn.commit()


def save_parse_log(oem, name, status, error_message=None, offers_count=0,
                   search_results_count=0, filtered_count=0):
    with _db_lock:
        conn = get_db_conn()
        conn.execute(
            """INSERT INTO parse_log
               (oem, name, status, error_message, offers_count, search_results_count, filtered_count, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (oem, name, status, error_message, offers_count,
             search_results_count, filtered_count, datetime.now().isoformat()),
        )
        conn.commit()


def get_stats() -> dict:
    conn = sqlite3.connect(str(DB_PATH))
    stats = {}
    for status in ("success", "not_found", "error", "filtered_fallback"):
        cursor = conn.execute("SELECT COUNT(*) FROM parse_log WHERE status = ?", (status,))
        stats[status] = cursor.fetchone()[0]
    cursor = conn.execute("SELECT COUNT(*) FROM artifacts")
    stats["total_artifacts"] = cursor.fetchone()[0]
    cursor = conn.execute("SELECT COUNT(DISTINCT oem) FROM parse_log")
    stats["total_processed"] = cursor.fetchone()[0]
    conn.close()
    return stats


# ---------------------------------------------------------------------------
# Proxy management
# ---------------------------------------------------------------------------
def parse_proxies(proxy_file: Path) -> list[dict]:
    proxies = []
    if not proxy_file.exists():
        return proxies
    with open(proxy_file) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            match = re.match(
                r'https?://([^:]+):(\d+):([^:]+):([^\[]+)\[([^\]]+)\]', line
            )
            if match:
                host, port, user, pwd, change_ip = match.groups()
                proxies.append({
                    "proxy_url": f"http://{user}:{pwd}@{host}:{port}",
                    "change_ip_url": change_ip,
                })
    logger.info(f"Loaded {len(proxies)} proxies")
    return proxies


# ---------------------------------------------------------------------------
# Session / Login via Playwright
# ---------------------------------------------------------------------------
def create_session(proxy_url: str = None) -> requests.Session:
    session = requests.Session()
    session.headers.update({
        "User-Agent": (
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/136.0.0.0 Safari/537.36"
        ),
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "ru-RU,ru;q=0.9,en;q=0.8",
        "Origin": BASE_URL,
    })
    if proxy_url:
        session.proxies = {"http": proxy_url, "https": proxy_url}
    return session


def login_playwright(proxy_url: str = None) -> dict | None:
    """Login via Playwright, return cookies dict or None on failure."""
    from playwright.sync_api import sync_playwright

    email = os.environ.get("UNICOM_LOGIN", "")
    password = os.environ.get("UNICOM_PASSWORD", "")
    if not email or not password:
        logger.error("UNICOM_LOGIN / UNICOM_PASSWORD not set in .env")
        return None

    try:
        with sync_playwright() as p:
            browser_args = {}
            if proxy_url:
                # Parse proxy for Playwright format
                # http://user:pass@host:port -> {server, username, password}
                m = re.match(r'https?://([^:]+):([^@]+)@([^:]+):(\d+)', proxy_url)
                if m:
                    browser_args["proxy"] = {
                        "server": f"http://{m.group(3)}:{m.group(4)}",
                        "username": m.group(1),
                        "password": m.group(2),
                    }

            browser = p.chromium.launch(headless=True, **browser_args)
            ctx = browser.new_context(
                user_agent=(
                    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/136.0.0.0 Safari/537.36"
                ),
                viewport={"width": 1920, "height": 1080},
            )
            page = ctx.new_page()
            page.goto(BASE_URL, wait_until="networkidle", timeout=30000)

            # Open login modal
            page.evaluate('window.dispatchEvent(new CustomEvent("open-login-modal"))')
            page.wait_for_timeout(2000)

            # Fill form
            page.fill('input[name="username"]', email)
            page.fill('input[name="password"]', password)
            remember = page.query_selector('input[name="_remember_me"]')
            if remember and not remember.is_checked():
                remember.check()

            # Submit
            page.click('button[type="submit"]')
            page.wait_for_timeout(3000)
            page.wait_for_load_state("networkidle", timeout=15000)

            cookies = ctx.cookies()
            cookie_dict = {c["name"]: c["value"] for c in cookies}
            browser.close()

            if "REMEMBERME" in cookie_dict:
                logger.info("Playwright login successful")
                return cookie_dict
            else:
                logger.error("Playwright login: no REMEMBERME cookie")
                return None

    except Exception as e:
        logger.error(f"Playwright login failed: {e}")
        return None


def apply_cookies(session: requests.Session, cookie_dict: dict):
    """Apply cookies dict to requests session."""
    for name, value in cookie_dict.items():
        session.cookies.set(name, value, domain="uniqom.ru", path="/")


def save_cookies(cookie_dict: dict, filepath: Path):
    filepath.parent.mkdir(parents=True, exist_ok=True)
    with open(filepath, "w") as f:
        json.dump(cookie_dict, f)


def load_cookies(filepath: Path) -> dict | None:
    if not filepath.exists():
        return None
    try:
        with open(filepath) as f:
            return json.load(f)
    except Exception:
        return None


def verify_session(session: requests.Session) -> bool:
    """Check if session is valid by making a test API call."""
    try:
        r = session.post(
            f"{SEARCH_API}?term=test&page=1&is_autocompleted=0",
            json={},
            headers={"Content-Type": "application/json"},
            timeout=15,
        )
        if r.status_code == 200:
            data = r.json()
            # Valid response has 'term' key
            return "term" in data
        return False
    except Exception:
        return False


def ensure_session(session: requests.Session, cookie_file: Path,
                   proxy_url: str = None) -> bool:
    """Ensure session is valid: try cached cookies, then Playwright login."""
    # Try cached cookies
    cached = load_cookies(cookie_file)
    if cached:
        apply_cookies(session, cached)
        if verify_session(session):
            logger.info("Using cached cookies")
            return True
        logger.info("Cached cookies expired, re-logging in...")

    # Playwright login
    cookie_dict = login_playwright(proxy_url)
    if cookie_dict:
        apply_cookies(session, cookie_dict)
        save_cookies(cookie_dict, cookie_file)
        return True
    return False


# ---------------------------------------------------------------------------
# Article normalization
# ---------------------------------------------------------------------------
def normalize_article(text: str) -> str:
    """Normalize: lowercase, only latin letters and digits."""
    return re.sub(r'[^a-z0-9]', '', text.lower())


# ---------------------------------------------------------------------------
# JSON API Search + Parse
# ---------------------------------------------------------------------------
def extract_offers_from_json(data: dict) -> list[dict]:
    """
    Extract all offers from search API JSON response.
    Returns flat list of offers with prices.
    """
    offers = []
    for section in data.get("sections", []):
        # Process both exacts and analogs
        for source_type, source_key in [("exact", "exacts"), ("analog", "analogs")]:
            items = section.get(source_key, {})
            # exacts can be list or dict, analogs is dict
            if isinstance(items, list):
                item_list = items
            elif isinstance(items, dict):
                item_list = items.values()
            else:
                continue

            for item in item_list:
                article = item.get("article", "")
                brand_name = item.get("brand_name", "")
                title = item.get("title", "")
                item_id = item.get("id", 0)
                crosses = item.get("crosses", {}) or {}
                crosses_string = item.get("crosses_string", "") or ""
                clear_article = item.get("clear_article", "") or ""

                # In-stock locations (with prices)
                for loc in item.get("locations", []):
                    price = loc.get("price", 0)
                    if not price or price <= 0:
                        continue
                    offers.append({
                        "article": article,
                        "clear_article": clear_article,
                        "brand": brand_name,
                        "title": title,
                        "price": float(price),
                        "rrp": float(loc.get("rrp", 0) or 0),
                        "warehouse": loc.get("place", ""),
                        "quantity": int(loc.get("count", 0) or 0),
                        "is_preorder": False,
                        "is_exact": source_type == "exact",
                        "item_id": item_id,
                        "crosses": crosses,
                        "crosses_string": crosses_string,
                    })

                # Preorder (no stock, but available to order)
                preorder = item.get("preorder")
                if preorder and preorder.get("price"):
                    price = preorder["price"]
                    if price > 0:
                        offers.append({
                            "article": article,
                            "clear_article": clear_article,
                            "brand": brand_name,
                            "title": title,
                            "price": float(price),
                            "rrp": float(preorder.get("rrp", 0) or 0),
                            "warehouse": "preorder",
                            "quantity": 0,
                            "is_preorder": True,
                            "is_exact": source_type == "exact",
                            "item_id": item_id,
                            "crosses": crosses,
                            "crosses_string": crosses_string,
                        })

    return offers


def match_offers_by_article(offers: list[dict], oem: str) -> tuple[list[dict], list[dict]]:
    """
    Filter offers where OEM appears in article, crosses, or crosses_string.
    Returns (matched, all_offers).
    """
    norm_oem = normalize_article(oem)
    matched = []

    for offer in offers:
        # Check article
        if norm_oem in normalize_article(offer["article"]):
            matched.append(offer)
            continue
        # Check clear_article
        if norm_oem in normalize_article(offer.get("clear_article", "")):
            matched.append(offer)
            continue
        # Check crosses dict values and keys
        crosses = offer.get("crosses", {})
        if crosses:
            for cross_brand, cross_art in crosses.items():
                if norm_oem in normalize_article(str(cross_art)):
                    matched.append(offer)
                    break
            else:
                # Check crosses_string
                if norm_oem in normalize_article(offer.get("crosses_string", "")):
                    matched.append(offer)
                    continue
        # Check title
        if norm_oem in normalize_article(offer.get("title", "")):
            matched.append(offer)

    return matched


def _do_search_request(oem: str, session: requests.Session) -> requests.Response:
    """Make search API request with retries for transient errors."""
    last_err = None
    for attempt in range(MAX_RETRIES):
        try:
            r = session.post(
                f"{SEARCH_API}?term={quote(oem)}&page=1&is_autocompleted=0",
                json={},
                headers={"Content-Type": "application/json",
                         "Referer": f"{BASE_URL}/search?term={quote(oem)}"},
                timeout=REQUEST_TIMEOUT,
            )
            return r
        except (requests.Timeout, requests.ConnectionError) as e:
            last_err = e
            if attempt < MAX_RETRIES - 1:
                time.sleep(2 * (attempt + 1))
    raise last_err


def search_and_parse(oem: str, name: str, session: requests.Session) -> dict:
    """Search OEM via JSON API, filter by article match."""
    result = {
        "status": "error",
        "offers": [],
        "all_offers_count": 0,
        "filtered_count": 0,
        "error": None,
    }

    try:
        r = _do_search_request(oem, session)

        if r.status_code in (401, 403, 302):
            result["error"] = "session_expired"
            return result

        if r.status_code != 200:
            result["error"] = f"HTTP {r.status_code}"
            return result

        try:
            data = r.json()
        except ValueError:
            if "login" in r.text[:500].lower():
                result["error"] = "session_expired"
            else:
                result["error"] = "invalid_json"
            return result

        if "term" not in data:
            result["error"] = "session_expired"
            return result

        all_offers = extract_offers_from_json(data)
        result["all_offers_count"] = len(all_offers)

        if not all_offers:
            result["status"] = "not_found"
            return result

        matched = match_offers_by_article(all_offers, oem)
        result["filtered_count"] = len(matched)

        if matched:
            result["offers"] = matched
            result["status"] = "success"
        else:
            fallback = all_offers[0]
            result["offers"] = [fallback]
            result["status"] = "filtered_fallback"
            logger.warning(
                f"OEM '{oem}': {len(all_offers)} results, 0 matched. "
                f"First: brand='{fallback['brand']}' art='{fallback['article']}' "
                f"crosses='{fallback.get('crosses_string', '')[:80]}'"
            )

    except requests.Timeout:
        result["error"] = "timeout"
    except requests.ConnectionError as e:
        result["error"] = f"connection: {str(e)[:100]}"
    except Exception as e:
        result["error"] = f"{type(e).__name__}: {str(e)[:200]}"
        logger.exception(f"Error parsing '{oem}'")

    return result


# ---------------------------------------------------------------------------
# Worker / batch processing
# ---------------------------------------------------------------------------
def process_item(oem, name, session, delay=DEFAULT_DELAY):
    result = search_and_parse(oem, name, session)

    if result["status"] == "error" and result["error"] == "session_expired":
        return result

    # Save to DB
    if result["status"] in ("success", "filtered_fallback"):
        best_price = float("inf")
        for offer in result["offers"]:
            price = offer["price"]
            if price <= 0:
                continue
            # Save only the best (cheapest) in-stock, or best preorder
            if price < best_price:
                best_price = price
            item_id = offer.get("item_id", 0)
            shop_link = f"{BASE_URL}/product/{item_id}" if item_id else f"{BASE_URL}/search?term={quote(oem)}"
            save_artifact(
                name=name, oem=oem, shop_link=shop_link, price=price,
                brand=offer.get("brand", ""),
                article_found=offer.get("article", ""),
                warehouse=offer.get("warehouse", ""),
                quantity=offer.get("quantity", 0),
                is_preorder=offer.get("is_preorder", False),
            )

    save_parse_log(
        oem=oem, name=name, status=result["status"],
        error_message=result.get("error"),
        offers_count=len(result["offers"]),
        search_results_count=result["all_offers_count"],
        filtered_count=result["filtered_count"],
    )

    time.sleep(delay + random.uniform(0, 0.1))
    return result


def process_batch(items, session, delay=DEFAULT_DELAY, batch_label="",
                  relogin_fn=None):
    stats = {"success": 0, "not_found": 0, "error": 0, "filtered_fallback": 0}
    start_time = time.time()

    for i, (oem, name) in enumerate(items):
        result = process_item(oem, name, session, delay)
        status = result["status"]

        if status == "error" and result.get("error") == "session_expired":
            if relogin_fn and relogin_fn():
                result = process_item(oem, name, session, delay)
                status = result["status"]
                if status == "error" and result.get("error") == "session_expired":
                    logger.error("Re-login failed, stopping batch")
                    stats["error"] += len(items) - i
                    break
            else:
                logger.error("Cannot re-login, stopping batch")
                stats["error"] += len(items) - i
                break

        stats[status] = stats.get(status, 0) + 1

        if (i + 1) % 10 == 0 or i == len(items) - 1:
            elapsed = time.time() - start_time
            rate = (i + 1) / elapsed if elapsed > 0 else 0
            logger.info(
                f"[{batch_label}] {i+1}/{len(items)} | "
                f"{rate:.2f}/s | OK:{stats['success']} NF:{stats['not_found']} "
                f"FB:{stats['filtered_fallback']} E:{stats['error']}"
            )

    return stats


def process_batch_multithreaded(items, proxies, workers=DEFAULT_WORKERS,
                                delay=DEFAULT_DELAY, batch_label=""):
    if not items:
        return {}

    chunk_size = max(1, len(items) // workers)
    chunks = [items[i:i + chunk_size] for i in range(0, len(items), chunk_size)]
    actual_workers = min(workers, len(chunks))
    total_stats = {"success": 0, "not_found": 0, "error": 0, "filtered_fallback": 0}

    def worker_fn(worker_id, chunk):
        proxy = proxies[worker_id % len(proxies)] if proxies else None
        proxy_url = proxy["proxy_url"] if proxy else None
        cookie_file = COOKIES_DIR / f"cookies_w{worker_id}.json"

        session = create_session(proxy_url)

        def relogin():
            cd = login_playwright(proxy_url)
            if cd:
                apply_cookies(session, cd)
                save_cookies(cd, cookie_file)
                return True
            return False

        if not ensure_session(session, cookie_file, proxy_url):
            logger.error(f"Worker-{worker_id}: login failed")
            return {"error": len(chunk)}

        return process_batch(
            chunk, session, delay,
            batch_label=f"{batch_label}/W{worker_id}",
            relogin_fn=relogin,
        )

    with ThreadPoolExecutor(max_workers=actual_workers) as executor:
        futures = {executor.submit(worker_fn, i, c): i for i, c in enumerate(chunks)}
        for future in as_completed(futures):
            wid = futures[future]
            try:
                ws = future.result()
                for k, v in ws.items():
                    total_stats[k] = total_stats.get(k, 0) + v
            except Exception as e:
                logger.error(f"Worker-{wid} crashed: {e}")

    return total_stats


# ---------------------------------------------------------------------------
# CSV Reader
# ---------------------------------------------------------------------------
def read_csv(path: Path) -> list[tuple[str, str]]:
    items = []
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.reader(f, delimiter=";")
        next(reader)  # skip header
        for row in reader:
            if len(row) < 2:
                continue
            name, oem = row[0].strip(), row[1].strip()
            if not oem:
                continue
            items.append((oem, name))
    logger.info(f"Read {len(items)} items from {path}")
    return items


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    import argparse

    parser = argparse.ArgumentParser(description="Uniqom.ru price parser")
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE)
    parser.add_argument("--workers", type=int, default=DEFAULT_WORKERS)
    parser.add_argument("--delay", type=float, default=DEFAULT_DELAY)
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--no-proxy", action="store_true")
    parser.add_argument("--test", type=int, default=0,
                        help="Test mode: process N items, 1 worker, no proxy")
    parser.add_argument("--stats", action="store_true")
    args = parser.parse_args()

    init_db()

    if args.stats:
        stats = get_stats()
        print("\n=== Parser Statistics ===")
        for k, v in stats.items():
            print(f"  {k}: {v}")
        return

    if args.test > 0:
        args.workers = 1
        args.limit = args.test
        args.batch_size = args.test
        args.no_proxy = True

    if not INPUT_CSV.exists():
        logger.error(f"Input CSV not found: {INPUT_CSV}")
        sys.exit(1)

    all_items = read_csv(INPUT_CSV)
    if not all_items:
        logger.error("No items to parse")
        sys.exit(1)

    completed = get_completed_oems()
    remaining = [(oem, name) for oem, name in all_items if oem not in completed]
    logger.info(f"Total: {len(all_items)}, Done: {len(completed)}, Remaining: {len(remaining)}")

    if not remaining:
        logger.info("All items already processed!")
        return

    if args.limit > 0:
        remaining = remaining[:args.limit]
        logger.info(f"Limited to {len(remaining)} items")

    proxies = []
    if not args.no_proxy:
        proxies = parse_proxies(PROXY_CONF)

    total_batches = (len(remaining) + args.batch_size - 1) // args.batch_size
    grand_stats = {"success": 0, "not_found": 0, "error": 0, "filtered_fallback": 0}
    grand_start = time.time()

    for batch_idx in range(total_batches):
        start = batch_idx * args.batch_size
        end = min(start + args.batch_size, len(remaining))
        batch = remaining[start:end]
        bl = f"B{batch_idx+1}/{total_batches}"

        logger.info(f"\n{'='*60}\n{bl}: items {start+1}-{end}/{len(remaining)}\n{'='*60}")

        if args.workers <= 1:
            cookie_file = COOKIES_DIR / "cookies_main.json"
            session = create_session()
            if not ensure_session(session, cookie_file):
                logger.error("Login failed!")
                sys.exit(1)

            def relogin():
                cd = login_playwright()
                if cd:
                    apply_cookies(session, cd)
                    save_cookies(cd, cookie_file)
                    return True
                return False

            batch_stats = process_batch(batch, session, args.delay, bl,
                                        relogin_fn=relogin)
        else:
            # Multi-threaded: direct workers + proxy workers combined
            # Login once upfront
            cookie_file = COOKIES_DIR / "cookies_main.json"
            cached = load_cookies(cookie_file)
            if cached:
                test_session = create_session()
                apply_cookies(test_session, cached)
                if not verify_session(test_session):
                    cached = None
            if not cached:
                logger.info("Logging in via Playwright...")
                cached = login_playwright(proxy_url=None)
                if cached:
                    save_cookies(cached, cookie_file)
                else:
                    logger.error("Login failed!")
                    sys.exit(1)

            shared_cookies = [cached]
            cookies_lock = threading.Lock()

            def mt_worker(worker_id, chunk, proxy_url=None):
                session = create_session(proxy_url)
                apply_cookies(session, shared_cookies[0])

                def relogin():
                    with cookies_lock:
                        test_s = create_session()
                        apply_cookies(test_s, shared_cookies[0])
                        if verify_session(test_s):
                            apply_cookies(session, shared_cookies[0])
                            return True
                        cd = login_playwright(proxy_url=None)
                        if cd:
                            shared_cookies[0] = cd
                            save_cookies(cd, cookie_file)
                            apply_cookies(session, cd)
                            return True
                        return False

                return process_batch(
                    chunk, session, args.delay,
                    batch_label=f"{bl}/W{worker_id}",
                    relogin_fn=relogin,
                )

            # Build worker list: N_DIRECT direct + len(proxies) proxy
            N_DIRECT = 5
            n_proxy = len(proxies) if proxies else 0
            total_workers = N_DIRECT + n_proxy
            total_workers = min(total_workers, len(batch))

            chunk_size = max(1, len(batch) // total_workers)
            chunks = [batch[i:i+chunk_size] for i in range(0, len(batch), chunk_size)]

            batch_stats = {"success": 0, "not_found": 0, "error": 0, "filtered_fallback": 0}
            logger.info(f"Starting {len(chunks)} workers ({N_DIRECT} direct + {n_proxy} proxy)...")

            with ThreadPoolExecutor(max_workers=len(chunks)) as executor:
                futures = {}
                for i, chunk in enumerate(chunks):
                    if i < N_DIRECT:
                        f = executor.submit(mt_worker, i, chunk, None)
                    else:
                        proxy_idx = (i - N_DIRECT) % len(proxies)
                        f = executor.submit(mt_worker, i, chunk, proxies[proxy_idx]["proxy_url"])
                    futures[f] = i

                for future in as_completed(futures):
                    try:
                        ws = future.result()
                        for k, v in ws.items():
                            batch_stats[k] = batch_stats.get(k, 0) + v
                    except Exception as e:
                        logger.error(f"Worker {futures[future]} crashed: {e}")

        for k, v in batch_stats.items():
            grand_stats[k] = grand_stats.get(k, 0) + v

        elapsed = time.time() - grand_start
        processed = end
        rate = processed / elapsed if elapsed > 0 else 0
        eta_h = (len(remaining) - processed) / rate / 3600 if rate > 0 else float("inf")

        logger.info(
            f"--- Progress: {processed}/{len(remaining)} | "
            f"{elapsed/3600:.2f}h elapsed | {rate:.2f}/s | ETA: {eta_h:.1f}h | {grand_stats}"
        )

    logger.info(f"\n{'='*60}\nPARSING COMPLETE\n{'='*60}")
    for k, v in get_stats().items():
        logger.info(f"  {k}: {v}")


if __name__ == "__main__":
    main()
