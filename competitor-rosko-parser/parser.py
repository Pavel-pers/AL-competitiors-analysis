"""
Rossko.ru price parser.
Searches by OEM codes from CSV, saves results to SQLite.
"""

import csv
import logging
import os
import queue
import re
import sqlite3
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path
from threading import Lock, Thread

import requests
from dotenv import load_dotenv

load_dotenv()

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
LOG_DIR = Path("logs")
LOG_DIR.mkdir(exist_ok=True)

log_file = LOG_DIR / f"parser_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(log_file, encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)
logger = logging.getLogger("rossko_parser")

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
ROSSKO_LOGIN = os.getenv("ROSSKO_LOGIN", "")
ROSSKO_PASSWORD = os.getenv("ROSSKO_PASSWORD", "")
ROSSKO_SUBDOMAIN = os.getenv("ROSSKO_SUBDOMEN", "ulan-ude")
BASE_URL = f"https://{ROSSKO_SUBDOMAIN}.rossko.ru"
SEARCH_API = "https://searchresult.rossko.ru/api/Search"
DELIVERY_API = "https://productcard.rossko.ru/api/Delivery/GetDeliverySchema"

DB_PATH = Path("rossko_prices.db")
CSV_PATH = Path("input/competitors_anlalysis.csv")

# ---------------------------------------------------------------------------
# Proxy helpers
# ---------------------------------------------------------------------------

def load_proxies(path: str = "proxy.conf") -> list[dict]:
    """Load proxies from proxy.conf. Returns list of {proxy, change_ip_url}."""
    proxies = []
    if not Path(path).exists():
        return proxies
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            # Format: http://host:port:user:pass[change_ip_url]
            match = re.match(r'^(http://[^:]+):(\d+):([^:]+):([^\[]+)\[([^\]]+)\]$', line)
            if match:
                host, port, user, password, change_url = match.groups()
                proxy_url = f"http://{user}:{password}@{host.replace('http://', '')}:{port}"
                proxies.append({
                    "proxy": {"http": proxy_url, "https": proxy_url},
                    "change_ip_url": change_url,
                })
    return proxies


def change_proxy_ip(change_url: str) -> bool:
    """Request IP change for a mobile proxy."""
    try:
        resp = requests.get(change_url, timeout=15)
        return resp.status_code == 200
    except Exception as e:
        logger.warning(f"Failed to change proxy IP: {e}")
        return False


# ---------------------------------------------------------------------------
# RosskoSession
# ---------------------------------------------------------------------------

class RosskoSession:
    """Authenticated session for rossko.ru API."""

    def __init__(self, city_subdomain: str = "ulan-ude", proxy: dict | None = None):
        self.base_url = f"https://{city_subdomain}.rossko.ru"
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": (
                "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/146.0.0.0 Safari/537.36"
            ),
            "Accept-Language": "ru,en-US;q=0.9,en;q=0.8",
        })
        if proxy:
            self.session.proxies.update(proxy)
        self._auth_session = ""
        self._logged_in = False
        self._address_guid = ""

    def login(self, email: str, password: str) -> bool:
        """Authenticate via POST /utils/."""
        # Step 1: Get initial cookies
        resp = self.session.get(self.base_url, timeout=30)
        if resp.status_code != 200:
            logger.error(f"Failed to load main page: {resp.status_code}")
            return False

        # Step 2: POST /utils/
        resp = self.session.post(
            f"{self.base_url}/utils/",
            data={
                "auth[email]": email,
                "auth[password]": password,
                "action": "auth",
                "type": "header",
            },
            headers={
                "X-Requested-With": "XMLHttpRequest",
                "Accept": "application/json, text/javascript, */*; q=0.01",
                "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
                "Origin": self.base_url,
                "Referer": f"{self.base_url}/",
            },
            timeout=30,
        )

        if resp.status_code != 200:
            logger.error(f"POST /utils/ -> {resp.status_code}")
            return False

        auth_cookie = self.session.cookies.get("auth")
        if not auth_cookie:
            logger.error("Cookie 'auth' not received after login")
            return False

        self._auth_session = auth_cookie
        self._logged_in = True
        logger.info(f"Logged in as {email} (token: {self._auth_session[:20]}...)")
        return True

    def _api_headers(self) -> dict:
        return {
            "authorization-session": self._auth_session,
            "authorization-domain": self.base_url,
        }

    def api_get(self, url: str, **kwargs) -> requests.Response:
        headers = kwargs.pop("headers", {})
        headers.update(self._api_headers())
        kwargs.setdefault("timeout", 30)
        return self.session.get(url, headers=headers, **kwargs)

    def get_address_guid(self) -> str:
        """Get default delivery address GUID."""
        if self._address_guid:
            return self._address_guid
        resp = self.api_get(DELIVERY_API, params={"newCart": "true"})
        if resp.status_code != 200:
            logger.error(f"GetDeliverySchema -> {resp.status_code}")
            return ""
        data = resp.json()
        addresses = data.get("addresses", [])
        if addresses:
            self._address_guid = addresses[0].get("pointGuid", "")
            logger.info(f"Address GUID: {self._address_guid}")
        return self._address_guid

    @property
    def is_logged_in(self) -> bool:
        return self._logged_in


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------

class SessionExpiredError(Exception):
    pass


# ---------------------------------------------------------------------------
# OEM normalization
# ---------------------------------------------------------------------------

def normalize_oem(oem: str) -> str:
    """Normalize OEM: lowercase, keep only latin letters and digits."""
    return re.sub(r'[^a-z0-9]', '', oem.lower())


# ---------------------------------------------------------------------------
# Search & filtering
# ---------------------------------------------------------------------------

def search_article(session: RosskoSession, article: str, address_guid: str, retries: int = 3) -> dict:
    """Search for an article on rossko.ru. Returns raw JSON response."""
    for attempt in range(retries):
        try:
            resp = session.api_get(
                SEARCH_API,
                params={
                    "searchString": article,
                    "CurrencyCode": "643",
                    "isFullTextSearch": "false",
                    "addressGuid": address_guid,
                    "deliveryType": "000000001",
                    "tariffTimings": "true",
                    "newCart": "true",
                },
            )
            if resp.status_code != 200:
                logger.warning(f"Search API {resp.status_code} for '{article}' (attempt {attempt+1})")
                if resp.status_code == 401:
                    raise SessionExpiredError("401 Unauthorized")
                if attempt < retries - 1:
                    time.sleep(2 ** attempt)
                    continue
                return {}
            try:
                data = resp.json()
            except Exception:
                body_preview = resp.text[:300].replace('\n', ' ')
                logger.warning(f"Invalid JSON for '{article}' (attempt {attempt+1}), len={len(resp.content)}, body: {body_preview}")
                if attempt < retries - 1:
                    time.sleep(2 ** attempt)
                    continue
                raise SessionExpiredError("Invalid JSON response - likely blocked or session expired")
            return data
        except requests.exceptions.Timeout:
            logger.warning(f"Timeout for '{article}' (attempt {attempt+1}/{retries})")
            if attempt < retries - 1:
                time.sleep(2 ** attempt)
        except requests.exceptions.ConnectionError as e:
            logger.warning(f"Connection error for '{article}': {e} (attempt {attempt+1}/{retries})")
            if attempt < retries - 1:
                time.sleep(2 ** attempt)
    return {}


def filter_offers(data: dict, oem: str) -> tuple[list[dict], list[dict]]:
    """
    Filter search results: keep only offers whose article contains the normalized OEM.
    Returns (matched_offers, all_offers_with_price).
    """
    normalized_oem = normalize_oem(oem)
    all_offers = []
    matched = []

    for group in data.get("results", []):
        for item in group.get("searchResults", []):
            part = item.get("part")
            if not part:
                continue
            offer = {
                "id": item.get("id", ""),
                "brand": item.get("brandName", ""),
                "article": item.get("article", ""),
                "name": item.get("goodsName", ""),
                "price": part.get("price", 0),
                "availability": part.get("availability", 0),
            }
            if offer["price"] <= 0:
                continue
            all_offers.append(offer)

            # Normalize the offer's article and check if OEM is in it
            normalized_article = normalize_oem(offer["article"])
            if normalized_oem in normalized_article or normalized_article in normalized_oem:
                matched.append(offer)

    return matched, all_offers


# ---------------------------------------------------------------------------
# Database (thread-safe queue-based writer)
# ---------------------------------------------------------------------------

class DBWriter:
    """Thread-safe SQLite writer using a queue and dedicated writer thread."""

    def __init__(self, db_path: Path):
        self.db_path = db_path
        self._queue: queue.Queue = queue.Queue()
        self._stop = False
        self._thread = Thread(target=self._writer_loop, daemon=True)
        self._init_db()
        self._thread.start()

    def _init_db(self):
        conn = sqlite3.connect(str(self.db_path))
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS artifacts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                shop_link TEXT NOT NULL,
                oem TEXT NOT NULL,
                price REAL NOT NULL,
                updated_at TIMESTAMP NOT NULL
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS parse_log (
                oem TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                results_count INTEGER DEFAULT 0,
                searched_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        conn.commit()
        conn.close()

    def _writer_loop(self):
        conn = sqlite3.connect(str(self.db_path))
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        batch = []
        while True:
            try:
                item = self._queue.get(timeout=0.5)
                if item is None:  # poison pill
                    break
                batch.append(item)
                # Drain queue for batch writes
                while not self._queue.empty() and len(batch) < 100:
                    item = self._queue.get_nowait()
                    if item is None:
                        self._flush_batch(conn, batch)
                        conn.close()
                        return
                    batch.append(item)
                self._flush_batch(conn, batch)
                batch = []
            except queue.Empty:
                if batch:
                    self._flush_batch(conn, batch)
                    batch = []
                if self._stop:
                    break
        if batch:
            self._flush_batch(conn, batch)
        conn.close()

    def _flush_batch(self, conn, batch):
        try:
            for op, args in batch:
                if op == "artifact":
                    conn.execute(
                        "INSERT INTO artifacts (name, shop_link, oem, price, updated_at) VALUES (?, ?, ?, ?, ?)",
                        args,
                    )
                elif op == "log":
                    conn.execute(
                        "INSERT OR REPLACE INTO parse_log (oem, status, results_count, searched_at) VALUES (?, ?, ?, ?)",
                        args,
                    )
            conn.commit()
        except Exception as e:
            logger.error(f"DB write error: {e}")

    def save_artifact(self, oem: str, offer: dict):
        self._queue.put(("artifact", (
            offer["name"],
            f"https://{ROSSKO_SUBDOMAIN}.rossko.ru/search?text={oem}",
            oem,
            offer["price"],
            datetime.now().isoformat(),
        )))

    def log_parsed(self, oem: str, status: str, count: int = 0):
        self._queue.put(("log", (oem, status, count, datetime.now().isoformat())))

    def get_already_parsed(self) -> set[str]:
        conn = sqlite3.connect(str(self.db_path))
        result = conn.execute("SELECT oem FROM parse_log")
        oems = {row[0] for row in result}
        conn.close()
        return oems

    def close(self):
        self._queue.put(None)  # poison pill
        self._thread.join(timeout=30)


# ---------------------------------------------------------------------------
# CSV reader
# ---------------------------------------------------------------------------

def read_oem_codes(csv_path: Path, oem_col: int = 1, name_col: int = 0) -> list[tuple[str, str]]:
    """Read (name, oem) pairs from CSV. Skip category/empty rows."""
    items = []
    seen = set()
    with open(csv_path, newline="", encoding="utf-8-sig") as f:
        reader = csv.reader(f, delimiter=";")
        header = next(reader)  # skip header
        logger.info(f"CSV header: {header}")
        for row in reader:
            if len(row) <= max(oem_col, name_col):
                continue
            oem = row[oem_col].strip()
            name = row[name_col].strip()
            if not oem:
                continue
            if oem in seen:
                continue
            seen.add(oem)
            items.append((name, oem))
    return items


def load_skip_oems(db_path: Path) -> set[str]:
    """Load OEMs from an existing DB to skip."""
    if not db_path.exists():
        return set()
    conn = sqlite3.connect(str(db_path))
    oems = set(r[0] for r in conn.execute("SELECT oem FROM parse_log"))
    conn.close()
    return oems


# ---------------------------------------------------------------------------
# Core parsing logic
# ---------------------------------------------------------------------------

def parse_single(
    session: RosskoSession,
    address_guid: str,
    oem: str,
    name: str,
    db: DBWriter,
    stats: dict,
    stats_lock: Lock,
) -> str:
    """Parse a single OEM code. Returns status string."""
    try:
        data = search_article(session, oem, address_guid)

        if not data or data.get("errorFlag"):
            with stats_lock:
                stats["no_results"] += 1
            db.log_parsed(oem, "no_results")
            return "no_results"

        matched, all_offers = filter_offers(data, oem)

        if matched:
            best = min(matched, key=lambda o: o["price"])
            db.save_artifact(oem, best)
            db.log_parsed(oem, "matched", len(matched))
            with stats_lock:
                stats["matched"] += 1
            return "matched"

        if all_offers:
            first = all_offers[0]
            logger.warning(
                f"OEM '{oem}': {len(all_offers)} offers found but none matched normalized OEM. "
                f"First offer: brand={first['brand']}, article={first['article']}, "
                f"name={first['name']}, price={first['price']}"
            )
            db.save_artifact(oem, first)
            db.log_parsed(oem, "fallback", len(all_offers))
            with stats_lock:
                stats["fallback"] += 1
            return "fallback"

        db.log_parsed(oem, "no_priced_offers")
        with stats_lock:
            stats["no_priced_offers"] += 1
        return "no_priced_offers"

    except SessionExpiredError:
        raise  # Let batch runner handle re-login
    except Exception as e:
        logger.error(f"Error parsing OEM '{oem}': {e}")
        with stats_lock:
            stats["errors"] += 1
        db.log_parsed(oem, "error")
        return "error"


# ---------------------------------------------------------------------------
# Main batch runner
# ---------------------------------------------------------------------------

def run_batch(
    items: list[tuple[str, str]],
    session: RosskoSession,
    address_guid: str,
    db: DBWriter,
    workers: int = 5,
    delay: float = 0.3,
    batch_label: str = "",
):
    """Run parsing for a batch of items."""
    stats = {
        "matched": 0,
        "fallback": 0,
        "no_results": 0,
        "no_priced_offers": 0,
        "errors": 0,
    }
    stats_lock = Lock()
    total = len(items)
    start_time = time.time()

    logger.info(f"{'='*60}")
    logger.info(f"Batch {batch_label}: {total} items, {workers} workers, {delay}s delay")
    logger.info(f"{'='*60}")

    if workers == 1:
        # Sequential mode
        for i, (name, oem) in enumerate(items):
            status = parse_single(session, address_guid, oem, name, db, stats, stats_lock)
            elapsed = time.time() - start_time
            rate = (i + 1) / elapsed if elapsed > 0 else 0
            if (i + 1) % 10 == 0 or i == total - 1:
                logger.info(
                    f"[{i+1}/{total}] {oem} -> {status} | "
                    f"rate={rate:.2f}/s | "
                    f"matched={stats['matched']} fallback={stats['fallback']} "
                    f"no_results={stats['no_results']} errors={stats['errors']}"
                )
            time.sleep(delay)
    else:
        # Threaded mode
        completed = 0
        completed_lock = Lock()

        session_expired = False

        def worker(name_oem):
            nonlocal completed, session_expired
            if session_expired:
                return "skipped"
            name, oem = name_oem
            try:
                status = parse_single(session, address_guid, oem, name, db, stats, stats_lock)
            except SessionExpiredError:
                session_expired = True
                return "session_expired"
            time.sleep(delay)
            with completed_lock:
                completed += 1
                c = completed
            if c % 50 == 0 or c == total:
                elapsed = time.time() - start_time
                rate = c / elapsed if elapsed > 0 else 0
                eta_seconds = (total - c) / rate if rate > 0 else 0
                eta_hours = eta_seconds / 3600
                logger.info(
                    f"[{c}/{total}] rate={rate:.2f}/s ETA={eta_hours:.1f}h | "
                    f"matched={stats['matched']} fallback={stats['fallback']} "
                    f"no_results={stats['no_results']} errors={stats['errors']}"
                )
            return status

        with ThreadPoolExecutor(max_workers=workers) as executor:
            list(executor.map(worker, items))

        if session_expired:
            raise SessionExpiredError("Session expired during batch")

    elapsed = time.time() - start_time
    rate = total / elapsed if elapsed > 0 else 0

    logger.info(f"{'='*60}")
    logger.info(f"Batch {batch_label} done in {elapsed:.1f}s ({rate:.2f}/s)")
    logger.info(f"  Matched:          {stats['matched']}")
    logger.info(f"  Fallback:         {stats['fallback']}")
    logger.info(f"  No results:       {stats['no_results']}")
    logger.info(f"  No priced offers: {stats['no_priced_offers']}")
    logger.info(f"  Errors:           {stats['errors']}")
    logger.info(f"{'='*60}")

    return stats


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main():
    # Parse CLI args
    import argparse
    parser = argparse.ArgumentParser(description="Rossko.ru price parser")
    parser.add_argument("--limit", type=int, default=0, help="Limit number of items (0=all)")
    parser.add_argument("--offset", type=int, default=0, help="Start from offset")
    parser.add_argument("--workers", type=int, default=1, help="Number of threads")
    parser.add_argument("--delay", type=float, default=0.5, help="Delay between requests (s)")
    parser.add_argument("--batch-size", type=int, default=100, help="Items per batch")
    parser.add_argument("--resume", action="store_true", help="Skip already parsed OEMs")
    parser.add_argument("--use-proxy", action="store_true", help="Use proxies from proxy.conf")
    parser.add_argument("--csv", type=str, default=str(CSV_PATH), help="Path to input CSV")
    parser.add_argument("--db", type=str, default=str(DB_PATH), help="Path to output SQLite DB")
    parser.add_argument("--oem-col", type=int, default=1, help="OEM column index in CSV (0-based)")
    parser.add_argument("--name-col", type=int, default=0, help="Name column index in CSV (0-based)")
    parser.add_argument("--skip-db", type=str, default="", help="Skip OEMs already in this DB")
    args = parser.parse_args()

    csv_path = Path(args.csv)
    db_path = Path(args.db)

    logger.info("Starting Rossko parser")
    logger.info(f"Config: workers={args.workers}, delay={args.delay}s, batch_size={args.batch_size}")
    logger.info(f"CSV: {csv_path}, DB: {db_path}")

    # Initialize DB
    db = DBWriter(db_path)
    logger.info(f"Database: {db_path}")

    # Read CSV
    all_items = read_oem_codes(csv_path, oem_col=args.oem_col, name_col=args.name_col)
    logger.info(f"Loaded {len(all_items)} unique OEM codes from CSV")

    # Skip OEMs from another DB
    if args.skip_db:
        skip_oems = load_skip_oems(Path(args.skip_db))
        before = len(all_items)
        all_items = [(n, o) for n, o in all_items if o not in skip_oems]
        logger.info(f"Skip-db: removed {before - len(all_items)} OEMs already in {args.skip_db}, {len(all_items)} remaining")

    # Resume support
    if args.resume:
        already_parsed = db.get_already_parsed()
        before = len(all_items)
        all_items = [(n, o) for n, o in all_items if o not in already_parsed]
        logger.info(f"Resume: skipping {before - len(all_items)} already parsed, {len(all_items)} remaining")

    # Apply offset/limit
    if args.offset:
        all_items = all_items[args.offset:]
    if args.limit:
        all_items = all_items[:args.limit]

    logger.info(f"Will parse {len(all_items)} items")

    if not all_items:
        logger.info("Nothing to parse!")
        return

    # Setup proxy
    proxy_dict = None
    if args.use_proxy:
        proxies = load_proxies()
        if proxies:
            proxy_dict = proxies[0]["proxy"]
            logger.info(f"Using proxy: {list(proxy_dict.values())[0][:40]}...")

    # Create session and login
    rossko = RosskoSession(city_subdomain=ROSSKO_SUBDOMAIN, proxy=proxy_dict)
    if not rossko.login(ROSSKO_LOGIN, ROSSKO_PASSWORD):
        logger.error("Login failed! Exiting.")
        sys.exit(1)

    # Get address GUID
    address_guid = rossko.get_address_guid()
    if not address_guid:
        logger.error("Failed to get address GUID! Exiting.")
        sys.exit(1)

    # Run in batches
    batch_size = args.batch_size
    total_batches = (len(all_items) + batch_size - 1) // batch_size

    overall_stats = {
        "matched": 0,
        "fallback": 0,
        "no_results": 0,
        "no_priced_offers": 0,
        "errors": 0,
    }

    def do_login():
        nonlocal rossko, address_guid
        rossko = RosskoSession(city_subdomain=ROSSKO_SUBDOMAIN, proxy=proxy_dict)
        if not rossko.login(ROSSKO_LOGIN, ROSSKO_PASSWORD):
            logger.error("Login failed!")
            return False
        address_guid = rossko.get_address_guid()
        return bool(address_guid)

    batch_idx = 0
    while batch_idx < total_batches:
        batch_start = batch_idx * batch_size
        batch_end = min(batch_start + batch_size, len(all_items))
        batch_items = all_items[batch_start:batch_end]

        # Filter out already parsed items (for retried batches after session expire)
        already = db.get_already_parsed()
        batch_items = [(n, o) for n, o in batch_items if o not in already]
        if not batch_items:
            batch_idx += 1
            continue

        label = f"{batch_idx + 1}/{total_batches}"

        try:
            batch_stats = run_batch(
                batch_items, rossko, address_guid, db,
                workers=args.workers, delay=args.delay, batch_label=label,
            )
        except SessionExpiredError:
            logger.warning("Session expired mid-batch! Re-logging in...")
            time.sleep(5)
            if not do_login():
                logger.error("Re-login failed, waiting 60s...")
                time.sleep(60)
                if not do_login():
                    logger.error("Re-login failed again. Exiting.")
                    break
            continue  # Retry same batch (already-parsed will be skipped)

        for k in overall_stats:
            overall_stats[k] += batch_stats[k]

        # Check error rate - if too many errors, re-login
        if batch_stats["errors"] > len(batch_items) * 0.3:
            logger.warning(f"High error rate ({batch_stats['errors']}/{len(batch_items)}), re-logging in...")
            time.sleep(5)
            do_login()

        batch_idx += 1

    # Final summary
    db.close()
    total_parsed = sum(overall_stats.values())
    logger.info(f"\n{'='*60}")
    logger.info(f"FINAL SUMMARY")
    logger.info(f"Total processed: {total_parsed}")
    for k, v in overall_stats.items():
        pct = (v / total_parsed * 100) if total_parsed > 0 else 0
        logger.info(f"  {k}: {v} ({pct:.1f}%)")
    logger.info(f"{'='*60}")


if __name__ == "__main__":
    main()
