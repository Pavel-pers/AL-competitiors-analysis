#!/usr/bin/env python3
"""MXGroup.ru price parser — searches by OEM articles and saves offers to SQLite."""

import csv
import logging
import os
import re
import sqlite3
import time
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path

import requests
from dotenv import load_dotenv

load_dotenv()

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
API_URL = "https://api.mxgroup.ru"
SITE_URL = "https://mxgroup.ru"
CLIENT_BASIC = "b3pfZnJvbnRfcHJvZDpXcTFzZWZ1eG9qbkhpaW5HNmMyeThBQXl2cTBTSHJBQw=="

DB_PATH = Path(__file__).parent / "mx_results.db"
CSV_PATH = Path(__file__).parent / "input" / "competitors_anlalysis.csv"
PROXY_CONF = Path(__file__).parent / "proxy.conf"

MX_LOGIN = os.getenv("MX-LOGIN", "")
MX_PASSWORD = os.getenv("MX-PASSWORD", "")

# Delays
DELAY_BETWEEN_REQUESTS = 0.05  # seconds between search+offers per article
DELAY_ON_RATE_LIMIT = 3       # seconds to wait on 429
DELAY_ON_ERROR = 2            # seconds on generic error before retry
MAX_RETRIES = 3
WORKERS = 60
MAX_PRODUCTS_PER_SEARCH = 1   # limit offers requests per article (1 = fastest)

# Polling offers-batch when 206
OFFERS_POLL_MAX = 3           # poll for partial content
OFFERS_POLL_DELAY = 1.0

# Threshold for fallback: if >30% of articles with results have all offers filtered out
FALLBACK_THRESHOLD = 0.30

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
LOG_DIR = Path(__file__).parent / "logs"
LOG_DIR.mkdir(exist_ok=True)

log_file = LOG_DIR / f"mx_parser_{datetime.now():%Y%m%d_%H%M%S}.log"

logger = logging.getLogger("mx_parser")
logger.setLevel(logging.DEBUG)

fh = logging.FileHandler(log_file, encoding="utf-8")
fh.setLevel(logging.DEBUG)
fh.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))

ch = logging.StreamHandler()
ch.setLevel(logging.INFO)
ch.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))

logger.addHandler(fh)
logger.addHandler(ch)

# ---------------------------------------------------------------------------
# Proxy helpers
# ---------------------------------------------------------------------------

def load_proxies(path: Path) -> list[dict]:
    """Parse proxy.conf into list of {proxy_url, change_ip_url}."""
    proxies = []
    if not path.exists():
        return proxies
    for line in path.read_text().strip().splitlines():
        line = line.strip()
        if not line:
            continue
        # Format: http://host:port:user:pass[change_ip_url]
        match = re.match(r'^(https?://[^:]+):(\d+):([^:]+):([^\[]+)\[(.+)\]$', line)
        if match:
            host, port, user, pwd, change_url = match.groups()
            proxy_url = f"http://{user}:{pwd}@{host.replace('http://', '').replace('https://', '')}:{port}"
            proxies.append({
                "proxy_url": proxy_url,
                "change_ip_url": change_url,
            })
    return proxies


def change_proxy_ip(proxy: dict) -> bool:
    """Call the change-IP endpoint for a mobile proxy."""
    try:
        resp = requests.get(proxy["change_ip_url"], timeout=15)
        logger.info(f"Change IP for proxy: {resp.status_code} {resp.text[:100]}")
        time.sleep(10)  # wait for new IP to stabilize
        return True
    except Exception as e:
        logger.error(f"Failed to change proxy IP: {e}")
        return False


# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------

def init_db(db_path: Path) -> None:
    """Create tables if not exist."""
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS artifacts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            shop_link TEXT NOT NULL DEFAULT '',
            oem TEXT NOT NULL,
            price REAL NOT NULL,
            brand TEXT NOT NULL DEFAULT '',
            delivery_days INTEGER,
            quantity INTEGER,
            warehouse TEXT DEFAULT '',
            search_oem TEXT NOT NULL,
            match_type TEXT DEFAULT '',
            updated_at TIMESTAMP NOT NULL
        );

        CREATE TABLE IF NOT EXISTS parse_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            oem TEXT NOT NULL,
            status TEXT NOT NULL,
            error_message TEXT DEFAULT '',
            offers_count INTEGER DEFAULT 0,
            filtered_count INTEGER DEFAULT 0,
            fallback_used INTEGER DEFAULT 0,
            created_at TIMESTAMP NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_parse_log_oem ON parse_log(oem);
        CREATE INDEX IF NOT EXISTS idx_parse_log_status ON parse_log(status);
        CREATE INDEX IF NOT EXISTS idx_artifacts_search_oem ON artifacts(search_oem);
    """)
    conn.close()


_local = threading.local()

def get_conn(db_path: Path) -> sqlite3.Connection:
    """Thread-local SQLite connection."""
    if not hasattr(_local, "conn") or _local.conn is None:
        _local.conn = sqlite3.connect(str(db_path), timeout=30)
        _local.conn.execute("PRAGMA journal_mode=WAL")
        _local.conn.execute("PRAGMA synchronous=NORMAL")
    return _local.conn


def get_completed_oems(db_path: Path) -> set[str]:
    """Return set of OEMs already successfully parsed."""
    conn = sqlite3.connect(str(db_path))
    cur = conn.execute("SELECT DISTINCT oem FROM parse_log WHERE status IN ('success', 'not_found', 'no_match', 'no_offers')")
    result = {row[0] for row in cur.fetchall()}
    conn.close()
    return result


def save_artifacts(db_path: Path, artifacts: list[dict]) -> None:
    """Save parsed artifacts to DB."""
    conn = get_conn(db_path)
    conn.executemany(
        """INSERT INTO artifacts (name, shop_link, oem, price, brand, delivery_days, quantity, warehouse, search_oem, match_type, updated_at)
           VALUES (:name, :shop_link, :oem, :price, :brand, :delivery_days, :quantity, :warehouse, :search_oem, :match_type, :updated_at)""",
        artifacts,
    )
    conn.commit()


def save_log(db_path: Path, oem: str, status: str, error_message: str = "",
             offers_count: int = 0, filtered_count: int = 0, fallback_used: int = 0) -> None:
    """Log parse attempt."""
    conn = get_conn(db_path)
    conn.execute(
        """INSERT INTO parse_log (oem, status, error_message, offers_count, filtered_count, fallback_used, created_at)
           VALUES (?, ?, ?, ?, ?, ?, ?)""",
        (oem, status, error_message, offers_count, filtered_count, fallback_used, datetime.now().isoformat()),
    )
    conn.commit()


# ---------------------------------------------------------------------------
# Normalization
# ---------------------------------------------------------------------------

def normalize_article(text: str) -> str:
    """Normalize: lowercase, keep only latin letters and digits."""
    return re.sub(r'[^a-z0-9]', '', text.lower())


# ---------------------------------------------------------------------------
# API Client
# ---------------------------------------------------------------------------

class MxGroupClient:
    """Thread-safe client for mxgroup.ru API."""

    def __init__(self, proxy: dict | None = None):
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": (
                "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                "(KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36"
            ),
            "Origin": SITE_URL,
            "Referer": f"{SITE_URL}/",
            "Accept": "application/json",
            "Content-Type": "application/json",
        })
        self.access_token = None
        self.session_id = None
        self.proxy = proxy
        if proxy:
            self.session.proxies = {
                "http": proxy["proxy_url"],
                "https": proxy["proxy_url"],
            }
        self._lock = threading.Lock()

    def login(self) -> bool:
        """Authenticate and obtain access token."""
        try:
            resp = self.session.post(
                f"{API_URL}/client/token",
                headers={
                    "Authorization": f"Basic {CLIENT_BASIC}",
                    "X-Session": "null",
                },
                json={
                    "grant_type": "password",
                    "username": MX_LOGIN,
                    "password": MX_PASSWORD,
                    "sign": "",
                    "expires": 0,
                },
                timeout=30,
            )
        except requests.RequestException as e:
            logger.error(f"Login connection error: {e}")
            return False

        if resp.status_code == 200:
            data = resp.json()
            self.access_token = data.get("access_token")
            self.session_id = self.session.cookies.get("sid") or data.get("session_id", "")
            self.session.headers["Authorization"] = f"Bearer {self.access_token}"
            self.session.headers["X-Session"] = self.session_id or self.access_token
            logger.info(f"Login OK, token: {self.access_token[:20]}...")
            return True
        else:
            logger.error(f"Login FAILED: {resp.status_code} {resp.text[:200]}")
            return False

    def refresh_session(self) -> bool:
        """Re-login to get fresh token."""
        with self._lock:
            logger.info("Refreshing session...")
            return self.login()

    def _check_rate_limit(self, resp: requests.Response) -> None:
        """Log rate limit headers if low."""
        remaining = resp.headers.get("X-Rate-Limit-Remaining")
        if remaining is not None:
            try:
                if int(remaining) < 50:
                    logger.warning(f"Rate limit low: {remaining}/{resp.headers.get('X-Rate-Limit-Limit')}")
            except ValueError:
                pass

    def search(self, article: str) -> dict | None:
        """Step 1: search by article. Returns parsed JSON or None."""
        for attempt in range(MAX_RETRIES):
            try:
                resp = self.session.get(
                    f"{API_URL}/search/batch/{requests.utils.quote(article)}",
                    timeout=30,
                )
                self._check_rate_limit(resp)

                if resp.status_code == 200:
                    return resp.json()
                elif resp.status_code == 401:
                    logger.warning(f"401 on search for {article}, refreshing session")
                    self.refresh_session()
                elif resp.status_code == 429:
                    logger.warning(f"429 rate limited on search for {article}")
                    time.sleep(DELAY_ON_RATE_LIMIT)
                else:
                    logger.warning(f"Search {article}: HTTP {resp.status_code}")
                    time.sleep(DELAY_ON_ERROR)
            except requests.RequestException as e:
                logger.error(f"Search {article} attempt {attempt+1} error: {e}")
                time.sleep(DELAY_ON_ERROR)
        return None

    def get_offers(self, product: dict) -> list[dict]:
        """Step 2: get offers for a product. Returns list of offer items."""
        payload = {
            "q": [product["uid"]],
            "c": product.get("crosses", []),
            "a": [],
            "o": [],
            "m": product.get("mode", ["number"]),
            "no": product.get("oem", ""),
            "puid": product.get("puid", ""),
            "guild": product.get("group_uid", ""),
            "trace": 0,
        }

        all_items = []
        seen_ids = set()
        for poll in range(OFFERS_POLL_MAX):
            resp = None
            for attempt in range(MAX_RETRIES):
                try:
                    resp = self.session.post(
                        f"{API_URL}/offers-batch",
                        json=payload,
                        timeout=30,
                    )
                    self._check_rate_limit(resp)

                    if resp.status_code == 200:
                        data = resp.json()
                        items = data.get("result", {}).get("items", [])
                        if isinstance(items, list):
                            for item in items:
                                iid = item.get("id", "")
                                if iid not in seen_ids:
                                    seen_ids.add(iid)
                                    all_items.append(item)
                        # Check if partial (206 in JSON body)
                        body_status = data.get("status_code", data.get("status", ""))
                        if body_status == 206 or body_status == "Partial content":
                            if poll < OFFERS_POLL_MAX - 1:
                                time.sleep(OFFERS_POLL_DELAY)
                        break
                    elif resp.status_code == 401:
                        logger.warning("401 on offers, refreshing session")
                        self.refresh_session()
                    elif resp.status_code == 429:
                        time.sleep(DELAY_ON_RATE_LIMIT)
                    else:
                        logger.warning(f"Offers HTTP {resp.status_code}")
                        time.sleep(DELAY_ON_ERROR)
                except requests.RequestException as e:
                    logger.error(f"Offers attempt {attempt+1} error: {e}")
                    time.sleep(DELAY_ON_ERROR)
            else:
                break  # all retries failed

            if resp is not None and resp.status_code == 200:
                data = resp.json()
                body_status = data.get("status_code", data.get("status", ""))
                if body_status != 206 and body_status != "Partial content":
                    break  # complete

        return all_items

    @staticmethod
    def extract_products(search_data: dict) -> list[dict]:
        """Extract products from search response."""
        products = []
        result = search_data.get("result", {})
        items = result.get("items", {})
        puid = search_data.get("request", {}).get("uid", "")

        for match_type in ("exact", "inexact"):
            groups = items.get(match_type, {})
            if not isinstance(groups, dict):
                continue
            for group_uid, group_data in groups.items():
                group_name = group_data.get("name", "")
                prods = group_data.get("products", {})
                if not isinstance(prods, dict):
                    continue
                for prod_uid, prod_data in prods.items():
                    # mode can be on product or group level
                    prod_mode = prod_data.get("mode") or group_data.get("mode", ["number"])
                    # group_uid from product.group.uid or the group key
                    prod_group = prod_data.get("group", {})
                    actual_group_uid = prod_group.get("uid", group_uid) if isinstance(prod_group, dict) else group_uid
                    products.append({
                        "uid": prod_data.get("uid", prod_uid),
                        "brand": prod_data.get("brand", ""),
                        "name": prod_data.get("name", ""),
                        "oem": prod_data.get("oem", ""),
                        "crosses": prod_data.get("c", []),
                        "group_uid": actual_group_uid,
                        "group_name": group_name,
                        "mode": prod_mode,
                        "puid": puid,
                        "match_type": match_type,
                    })
        return products


# ---------------------------------------------------------------------------
# Core parsing logic
# ---------------------------------------------------------------------------

def parse_article(client: MxGroupClient, oem: str, db_path: Path) -> dict:
    """
    Parse a single OEM article: search -> filter products -> get offers -> save.
    Returns stats dict.
    """
    stats = {"oem": oem, "status": "error", "offers_count": 0, "filtered_count": 0, "fallback_used": 0}

    # Step 1: Search
    search_data = client.search(oem)
    if search_data is None:
        stats["status"] = "error"
        save_log(db_path, oem, "error", "search request failed")
        return stats

    if search_data.get("status") != "OK" and search_data.get("result", {}).get("items") is None:
        stats["status"] = "not_found"
        save_log(db_path, oem, "not_found", f"status={search_data.get('status')}")
        return stats

    # Extract products
    products = client.extract_products(search_data)
    if not products:
        stats["status"] = "not_found"
        save_log(db_path, oem, "not_found", "no products in search results")
        return stats

    # Filter products: name must contain the normalized OEM
    norm_oem = normalize_article(oem)
    matched_products = []
    all_product_names = []
    for p in products:
        all_product_names.append(f"{p['brand']} {p['name']} (oem={p['oem']})")
        norm_name = normalize_article(p["name"])
        norm_prod_oem = normalize_article(p["oem"])
        if norm_oem in norm_name or norm_oem in norm_prod_oem:
            matched_products.append(p)

    fallback_used = False
    if not matched_products and products:
        # No products matched by name — log warning and use first product as fallback
        logger.warning(
            f"OEM {oem}: {len(products)} products found but none matched by article. "
            f"Products: {all_product_names[:5]}. Using first as fallback."
        )
        matched_products = [products[0]]
        fallback_used = True
        stats["fallback_used"] = 1

    # Step 2: Get offers for matched products (limit to avoid too many requests)
    all_offers = []
    for prod in matched_products[:MAX_PRODUCTS_PER_SEARCH]:
        offers_items = client.get_offers(prod)
        for item in offers_items:
            # Price is nested: {basePrice, discountPrice, ...}
            price_obj = item.get("price", {})
            if isinstance(price_obj, dict):
                price = price_obj.get("discountPrice") or price_obj.get("basePrice") or 0
            elif isinstance(price_obj, (int, float)):
                price = price_obj
            else:
                price = 0
            if not price:
                continue

            # Quantity from remain.value
            remain = item.get("remain", {})
            quantity = remain.get("value", 0) if isinstance(remain, dict) else 0

            # Delivery days from dlvr.days or remain.shipmentDelayDays
            dlvr = item.get("dlvr", {})
            delivery_days = None
            if isinstance(dlvr, dict):
                delivery_days = dlvr.get("days")
                if delivery_days is None:
                    dlvr_name = dlvr.get("name", "")
            if delivery_days is None and isinstance(remain, dict):
                sdd = remain.get("shipmentDelayDays", [])
                if sdd:
                    delivery_days = max(sdd) if isinstance(sdd, list) else sdd

            # Warehouse/salepoint
            warehouse = ""
            if isinstance(dlvr, dict):
                warehouse = dlvr.get("name", "")

            shop_link = f"{SITE_URL}/b/search/n/{oem}"

            all_offers.append({
                "name": prod.get("name", ""),
                "shop_link": shop_link,
                "oem": prod.get("oem", oem),
                "price": float(price),
                "brand": prod.get("brand", ""),
                "delivery_days": delivery_days,
                "quantity": quantity,
                "warehouse": warehouse,
                "search_oem": oem,
                "match_type": prod.get("match_type", ""),
                "updated_at": datetime.now().isoformat(),
            })

    stats["offers_count"] = len(all_offers)
    stats["filtered_count"] = len(products) - len(matched_products)

    if all_offers:
        save_artifacts(db_path, all_offers)
        stats["status"] = "success"
        save_log(db_path, oem, "success", "", len(all_offers), stats["filtered_count"], stats["fallback_used"])
    elif matched_products:
        # Products matched but no offers with prices
        stats["status"] = "no_offers"
        save_log(db_path, oem, "no_offers", "products found but no priced offers", 0, stats["filtered_count"], stats["fallback_used"])
    else:
        stats["status"] = "no_match"
        save_log(db_path, oem, "no_match", f"all {len(products)} products filtered out")

    return stats


# ---------------------------------------------------------------------------
# CSV reading
# ---------------------------------------------------------------------------

def load_oems(csv_path: Path) -> list[str]:
    """Load unique OEM numbers from CSV."""
    oems = []
    seen = set()
    with open(csv_path, newline="", encoding="utf-8") as f:
        reader = csv.reader(f, delimiter=";")
        next(reader)  # skip header
        for row in reader:
            if len(row) >= 2 and row[1].strip():
                oem = row[1].strip()
                if oem not in seen:
                    seen.add(oem)
                    oems.append(oem)
    return oems


# ---------------------------------------------------------------------------
# Batch runner
# ---------------------------------------------------------------------------

def run_batch(oems: list[str], client: MxGroupClient, db_path: Path,
              workers: int = WORKERS, delay: float = DELAY_BETWEEN_REQUESTS) -> dict:
    """
    Run a batch of OEMs. Returns aggregated stats.
    """
    batch_stats = {
        "total": len(oems),
        "success": 0,
        "not_found": 0,
        "no_offers": 0,
        "no_match": 0,
        "error": 0,
        "fallback_used": 0,
        "total_offers": 0,
    }

    start_time = time.time()
    completed = 0

    def process_oem(oem: str) -> dict:
        nonlocal completed
        result = parse_article(client, oem, db_path)
        time.sleep(delay)
        completed += 1
        if completed % 10 == 0 or completed == len(oems):
            elapsed = time.time() - start_time
            rate = completed / elapsed if elapsed > 0 else 0
            remaining = len(oems) - completed
            eta_sec = remaining / rate if rate > 0 else 0
            logger.info(
                f"Progress: {completed}/{len(oems)} | "
                f"Rate: {rate:.2f}/s | ETA: {eta_sec/60:.1f}min | "
                f"Success: {batch_stats['success']} | NotFound: {batch_stats['not_found']} | "
                f"Errors: {batch_stats['error']}"
            )
        return result

    if workers <= 1:
        for oem in oems:
            result = process_oem(oem)
            batch_stats[result["status"]] = batch_stats.get(result["status"], 0) + 1
            batch_stats["total_offers"] += result["offers_count"]
            batch_stats["fallback_used"] += result["fallback_used"]
    else:
        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = {executor.submit(process_oem, oem): oem for oem in oems}
            for future in as_completed(futures):
                oem = futures[future]
                try:
                    result = future.result()
                    batch_stats[result["status"]] = batch_stats.get(result["status"], 0) + 1
                    batch_stats["total_offers"] += result["offers_count"]
                    batch_stats["fallback_used"] += result["fallback_used"]
                except Exception as e:
                    logger.error(f"Worker exception for {oem}: {e}")
                    batch_stats["error"] += 1

    elapsed = time.time() - start_time
    rate = batch_stats["total"] / elapsed if elapsed > 0 else 0
    logger.info(
        f"\n=== Batch complete ===\n"
        f"Total: {batch_stats['total']} | Elapsed: {elapsed:.1f}s ({elapsed/60:.1f}min)\n"
        f"Rate: {rate:.2f} articles/sec\n"
        f"Success: {batch_stats['success']} | NotFound: {batch_stats['not_found']} | "
        f"NoOffers: {batch_stats.get('no_offers', 0)} | NoMatch: {batch_stats.get('no_match', 0)} | "
        f"Errors: {batch_stats['error']}\n"
        f"Total offers saved: {batch_stats['total_offers']} | Fallbacks used: {batch_stats['fallback_used']}"
    )

    # Check fallback threshold
    with_results = batch_stats["success"] + batch_stats.get("no_offers", 0) + batch_stats.get("no_match", 0)
    if with_results > 0:
        fallback_ratio = batch_stats["fallback_used"] / with_results
        if fallback_ratio > FALLBACK_THRESHOLD:
            logger.warning(
                f"HIGH FALLBACK RATE: {fallback_ratio:.1%} of articles with results used fallback. "
                f"Check article matching logic!"
            )

    return batch_stats


# ---------------------------------------------------------------------------
# Multi-proxy runner: distributes OEMs across multiple proxy-backed clients
# ---------------------------------------------------------------------------

def run_multi_proxy(oems: list[str], proxies: list[dict], db_path: Path,
                    workers_per_proxy: int = 3, delay: float = DELAY_BETWEEN_REQUESTS) -> dict:
    """
    Run OEMs distributed across multiple proxies for parallel throughput.
    Each proxy gets its own client (login) and its own set of workers.
    """
    # Create and login clients for each proxy
    clients = []
    # Also use a direct (no-proxy) client
    direct_client = MxGroupClient(proxy=None)
    if direct_client.login():
        clients.append(("direct", direct_client))
    else:
        logger.error("Direct client login failed")

    for i, proxy in enumerate(proxies):
        client = MxGroupClient(proxy=proxy)
        if client.login():
            clients.append((f"proxy-{i}", client))
            logger.info(f"Proxy {i} logged in OK")
        else:
            logger.warning(f"Proxy {i} login failed, skipping")

    if not clients:
        logger.error("No clients available!")
        return {"total": len(oems), "success": 0, "error": len(oems)}

    logger.info(f"Active clients: {len(clients)} (1 direct + {len(clients)-1} proxy)")

    total_workers = len(clients) * workers_per_proxy
    logger.info(f"Total workers: {total_workers} ({workers_per_proxy} per client)")

    batch_stats = {
        "total": len(oems), "success": 0, "not_found": 0, "no_offers": 0,
        "no_match": 0, "error": 0, "fallback_used": 0, "total_offers": 0,
    }

    start_time = time.time()
    completed = [0]  # mutable for closure
    stats_lock = threading.Lock()

    def process_oem(oem_and_client: tuple) -> dict:
        oem, (client_name, client) = oem_and_client
        result = parse_article(client, oem, db_path)
        time.sleep(delay)

        with stats_lock:
            completed[0] += 1
            batch_stats[result["status"]] = batch_stats.get(result["status"], 0) + 1
            batch_stats["total_offers"] += result["offers_count"]
            batch_stats["fallback_used"] += result["fallback_used"]

            c = completed[0]
            if c % 50 == 0 or c == len(oems):
                elapsed = time.time() - start_time
                rate = c / elapsed if elapsed > 0 else 0
                remaining = len(oems) - c
                eta_sec = remaining / rate if rate > 0 else 0
                logger.info(
                    f"Progress: {c}/{len(oems)} | "
                    f"Rate: {rate:.2f}/s | ETA: {eta_sec/3600:.1f}h | "
                    f"Success: {batch_stats['success']} | NotFound: {batch_stats['not_found']} | "
                    f"NoOffers: {batch_stats['no_offers']} | Errors: {batch_stats['error']}"
                )
        return result

    # Distribute OEMs round-robin across clients
    assignments = []
    for i, oem in enumerate(oems):
        client_info = clients[i % len(clients)]
        assignments.append((oem, client_info))

    with ThreadPoolExecutor(max_workers=total_workers) as executor:
        futures = {executor.submit(process_oem, a): a[0] for a in assignments}
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                oem = futures[future]
                logger.error(f"Worker exception for {oem}: {e}")
                with stats_lock:
                    batch_stats["error"] += 1

    elapsed = time.time() - start_time
    rate = batch_stats["total"] / elapsed if elapsed > 0 else 0
    logger.info(
        f"\n=== Batch complete ===\n"
        f"Total: {batch_stats['total']} | Elapsed: {elapsed:.1f}s ({elapsed/60:.1f}min)\n"
        f"Rate: {rate:.2f} articles/sec\n"
        f"Success: {batch_stats['success']} | NotFound: {batch_stats['not_found']} | "
        f"NoOffers: {batch_stats.get('no_offers', 0)} | NoMatch: {batch_stats.get('no_match', 0)} | "
        f"Errors: {batch_stats['error']}\n"
        f"Total offers saved: {batch_stats['total_offers']} | Fallbacks used: {batch_stats['fallback_used']}"
    )
    return batch_stats


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    import argparse

    parser = argparse.ArgumentParser(description="MXGroup price parser")
    parser.add_argument("--limit", type=int, default=0, help="Limit number of OEMs to parse (0=all)")
    parser.add_argument("--batch-size", type=int, default=1000, help="Batch size for processing")
    parser.add_argument("--workers-per-proxy", type=int, default=3, help="Workers per proxy/client")
    parser.add_argument("--delay", type=float, default=DELAY_BETWEEN_REQUESTS, help="Delay between requests per worker")
    parser.add_argument("--max-proxies", type=int, default=5, help="Max proxies to use (0=all)")
    parser.add_argument("--no-proxy", action="store_true", help="Don't use proxy, single direct client")
    args = parser.parse_args()

    logger.info("=== MXGroup Parser starting ===")

    # Init DB
    init_db(DB_PATH)
    logger.info(f"Database: {DB_PATH}")

    # Load OEMs
    all_oems = load_oems(CSV_PATH)
    logger.info(f"Total unique OEMs from CSV: {len(all_oems)}")

    # Resume: skip already parsed
    completed_oems = get_completed_oems(DB_PATH)
    remaining_oems = [o for o in all_oems if o not in completed_oems]
    logger.info(f"Already parsed: {len(completed_oems)} | Remaining: {len(remaining_oems)}")

    if args.limit > 0:
        remaining_oems = remaining_oems[:args.limit]
        logger.info(f"Limited to: {len(remaining_oems)}")

    if not remaining_oems:
        logger.info("Nothing to parse, all done!")
        return

    # Load proxies
    proxies = []
    if not args.no_proxy:
        proxies = load_proxies(PROXY_CONF)
        if args.max_proxies > 0:
            proxies = proxies[:args.max_proxies]
        logger.info(f"Loaded {len(proxies)} proxies")

    if args.no_proxy:
        # Single client mode
        client = MxGroupClient()
        if not client.login():
            logger.error("Login failed")
            return
        total_start = time.time()
        for i in range(0, len(remaining_oems), args.batch_size):
            batch = remaining_oems[i:i + args.batch_size]
            logger.info(f"\nBatch: {len(batch)} articles (progress: {i}/{len(remaining_oems)})")
            run_batch(batch, client, DB_PATH, workers=args.workers_per_proxy * 5, delay=args.delay)
    else:
        # Multi-proxy mode
        total_start = time.time()
        total_processed = 0

        for i in range(0, len(remaining_oems), args.batch_size):
            batch = remaining_oems[i:i + args.batch_size]
            logger.info(f"\n{'='*60}\nBatch: {len(batch)} articles (progress: {i}/{len(remaining_oems)})\n{'='*60}")

            stats = run_multi_proxy(batch, proxies, DB_PATH,
                                    workers_per_proxy=args.workers_per_proxy, delay=args.delay)
            total_processed += stats["total"]

            overall_elapsed = time.time() - total_start
            overall_rate = total_processed / overall_elapsed if overall_elapsed > 0 else 0
            remaining_count = len(remaining_oems) - total_processed
            eta_hours = (remaining_count / overall_rate / 3600) if overall_rate > 0 else 0
            logger.info(
                f"\n--- Overall: {total_processed}/{len(remaining_oems)} "
                f"({total_processed/len(remaining_oems)*100:.1f}%) | "
                f"Rate: {overall_rate:.2f}/s | ETA: {eta_hours:.1f}h ---"
            )

    overall_elapsed = time.time() - total_start
    logger.info(
        f"\n{'='*60}\n=== FINISHED ===\n"
        f"Total time: {overall_elapsed/3600:.2f}h\n{'='*60}"
    )


if __name__ == "__main__":
    main()
