#!/usr/bin/env python3
"""
Berg.ru price parser.
Uses undetected-chromedriver for Qrator bypass, then requests for fast parsing.
"""

import csv
import json
import logging
import os
import random
import re
import sqlite3
import sys
import time
import threading
import subprocess
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import requests
from bs4 import BeautifulSoup

# ─── Configuration ────────────────────────────────────────────────────────────

BASE_DIR = Path(__file__).parent
INPUT_CSV = BASE_DIR / "input" / "competitors_anlalysis.csv"
PROXY_CONF = BASE_DIR / "proxy.conf"
ENV_FILE = BASE_DIR / ".env"
DB_PATH = BASE_DIR / "berg_results.db"
LOG_DIR = BASE_DIR / "logs"
LOG_DIR.mkdir(exist_ok=True)

SEARCH_URL = "https://berg.ru/search"
LOGIN_URL = "https://berg.ru/login"
LOGIN_CHECK_URL = "https://berg.ru/login_check"

REQUEST_TIMEOUT = 15
MAX_RETRIES = 3
DELAY_BETWEEN_REQUESTS = 1.0
DELAY_AFTER_ERROR = 5.0
DELAY_AFTER_BLOCK = 15.0

# ─── Logging setup ────────────────────────────────────────────────────────────

def setup_logging():
    log_file = LOG_DIR / f"berg_parser_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"

    root = logging.getLogger()
    root.setLevel(logging.DEBUG)

    # Remove existing handlers
    for h in root.handlers[:]:
        root.removeHandler(h)

    fh = logging.FileHandler(log_file, encoding="utf-8")
    fh.setLevel(logging.DEBUG)
    fh.setFormatter(logging.Formatter(
        "%(asctime)s [%(levelname)s] [%(name)s] %(message)s"
    ))

    ch = logging.StreamHandler(sys.stdout)
    ch.setLevel(logging.INFO)
    ch.setFormatter(logging.Formatter(
        "%(asctime)s [%(levelname)s] %(message)s"
    ))

    root.addHandler(fh)
    root.addHandler(ch)

    return logging.getLogger("berg_parser")


logger = setup_logging()

# ─── Credentials ──────────────────────────────────────────────────────────────

def load_credentials() -> tuple[str, str]:
    creds = {}
    with open(ENV_FILE, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            if "=" in line:
                key, val = line.split("=", 1)
            elif ":" in line:
                key, val = line.split(":", 1)
            else:
                continue
            creds[key.strip().upper()] = val.strip()

    username = creds.get("BERG-LOGIN", creds.get("BERG_USERNAME", creds.get("LOGIN", "")))
    password = creds.get("BERG-PASSWORD", creds.get("BERG_PASSWORD", creds.get("PASSWORD", "")))
    if not username or not password:
        raise ValueError(f"Missing credentials in .env. Found keys: {list(creds.keys())}")
    return username, password


# ─── Proxy management ─────────────────────────────────────────────────────────

@dataclass
class ProxyInfo:
    host: str
    port: str
    username: str
    password: str
    change_ip_url: str

    @property
    def proxy_url(self) -> str:
        return f"http://{self.username}:{self.password}@{self.host}:{self.port}"

    @property
    def proxies_dict(self) -> dict:
        url = self.proxy_url
        return {"http": url, "https": url}

    @property
    def chrome_arg(self) -> str:
        return f"http://{self.host}:{self.port}"


def load_proxies() -> list[ProxyInfo]:
    proxies = []
    with open(PROXY_CONF, "r") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            match = re.match(
                r'http://([^:]+):(\d+):([^:]+):([^\[]+)\[([^\]]+)\]', line
            )
            if match:
                proxies.append(ProxyInfo(
                    host=match.group(1),
                    port=match.group(2),
                    username=match.group(3),
                    password=match.group(4),
                    change_ip_url=match.group(5),
                ))
    logger.info(f"Loaded {len(proxies)} proxies")
    return proxies


def change_proxy_ip(proxy: ProxyInfo) -> bool:
    try:
        resp = requests.get(proxy.change_ip_url, timeout=15)
        logger.debug(f"IP change proxy :{proxy.port} -> {resp.status_code}")
        return resp.status_code == 200
    except Exception as e:
        logger.warning(f"IP change failed :{proxy.port}: {e}")
        return False


# ─── Qrator bypass via undetected-chromedriver ────────────────────────────────

def ensure_xvfb():
    """Ensure Xvfb is running."""
    try:
        result = subprocess.run(["pgrep", "Xvfb"], capture_output=True)
        if result.returncode != 0:
            subprocess.Popen(
                ["Xvfb", ":99", "-screen", "0", "1920x1080x24"],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
            )
            time.sleep(1)
    except FileNotFoundError:
        pass
    os.environ["DISPLAY"] = ":99"


def get_qrator_cookies(proxy: ProxyInfo = None) -> dict:
    """Use undetected-chromedriver to solve Qrator challenge and get cookies."""
    import undetected_chromedriver as uc

    ensure_xvfb()

    options = uc.ChromeOptions()
    options.add_argument("--no-sandbox")
    options.add_argument("--disable-dev-shm-usage")
    options.add_argument("--lang=ru-RU")
    if proxy:
        options.add_argument(f"--proxy-server={proxy.chrome_arg}")

    logger.info(f"Starting UC browser{' with proxy :' + proxy.port if proxy else ''}...")
    driver = uc.Chrome(options=options, version_main=146)

    try:
        driver.get("https://berg.ru/")
        time.sleep(12)

        title = driver.title
        cookies = {c["name"]: c["value"] for c in driver.get_cookies()}
        ua = driver.execute_script("return navigator.userAgent")

        if "qrator_jsid" in cookies:
            logger.info(f"Qrator bypass OK. Title: {title[:50]}")
        else:
            logger.warning(f"Qrator bypass may have failed. Cookies: {list(cookies.keys())}")

        return {"cookies": cookies, "user_agent": ua}
    finally:
        try:
            driver.quit()
        except Exception:
            pass


# ─── Database ─────────────────────────────────────────────────────────────────

class Database:
    def __init__(self, db_path: Path):
        self.db_path = db_path
        self._local = threading.local()
        self._init_db()

    def _get_conn(self) -> sqlite3.Connection:
        if not hasattr(self._local, "conn") or self._local.conn is None:
            self._local.conn = sqlite3.connect(str(self.db_path), timeout=30)
            self._local.conn.execute("PRAGMA journal_mode=WAL")
            self._local.conn.execute("PRAGMA synchronous=NORMAL")
        return self._local.conn

    def _init_db(self):
        conn = sqlite3.connect(str(self.db_path))
        conn.execute("""
            CREATE TABLE IF NOT EXISTS artifacts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                shop_link TEXT NOT NULL,
                oem TEXT NOT NULL,
                price REAL NOT NULL,
                brand TEXT,
                article TEXT,
                description TEXT,
                warehouse TEXT,
                quantity INTEGER,
                delivery_date TEXT,
                is_analog INTEGER DEFAULT 0,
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
                created_at TIMESTAMP NOT NULL
            )
        """)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_artifacts_oem ON artifacts(oem)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_parse_log_oem ON parse_log(oem)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_parse_log_status ON parse_log(status)")
        conn.commit()
        conn.close()
        logger.info(f"Database initialized at {self.db_path}")

    def save_offers(self, offers: list[dict]):
        if not offers:
            return
        conn = self._get_conn()
        conn.executemany("""
            INSERT INTO artifacts (name, shop_link, oem, price, brand, article,
                                   description, warehouse, quantity, delivery_date,
                                   is_analog, updated_at)
            VALUES (:name, :shop_link, :oem, :price, :brand, :article,
                    :description, :warehouse, :quantity, :delivery_date,
                    :is_analog, :updated_at)
        """, offers)
        conn.commit()

    def log_parse(self, oem: str, name: str, status: str,
                  error_message: str = None, offers_count: int = 0):
        conn = self._get_conn()
        conn.execute("""
            INSERT INTO parse_log (oem, name, status, error_message, offers_count, created_at)
            VALUES (?, ?, ?, ?, ?, ?)
        """, (oem, name, status, error_message, offers_count, datetime.now().isoformat()))
        conn.commit()

    def get_completed_oems(self) -> set[str]:
        conn = self._get_conn()
        rows = conn.execute(
            "SELECT DISTINCT oem FROM parse_log WHERE status IN ('success', 'not_found')"
        ).fetchall()
        return {r[0] for r in rows}

    def get_stats(self) -> dict:
        conn = self._get_conn()
        total = conn.execute("SELECT COUNT(DISTINCT oem) FROM parse_log").fetchone()[0]
        success = conn.execute("SELECT COUNT(DISTINCT oem) FROM parse_log WHERE status='success'").fetchone()[0]
        not_found = conn.execute("SELECT COUNT(DISTINCT oem) FROM parse_log WHERE status='not_found'").fetchone()[0]
        errors = conn.execute("SELECT COUNT(DISTINCT oem) FROM parse_log WHERE status='error'").fetchone()[0]
        total_offers = conn.execute("SELECT COUNT(*) FROM artifacts").fetchone()[0]
        return {
            "total_processed": total,
            "success": success,
            "not_found": not_found,
            "errors": errors,
            "total_offers": total_offers,
        }


# ─── Berg Worker ──────────────────────────────────────────────────────────────

class BergWorker:
    def __init__(self, worker_id: int, proxy: ProxyInfo | None, username: str, password: str):
        self.worker_id = worker_id
        self.proxy = proxy
        self.username = username
        self.password = password
        self.session = requests.Session()
        self.logged_in = False
        self.request_count = 0
        self.error_count = 0
        self.block_count = 0
        self.log = logging.getLogger(f"worker-{worker_id}")
        self._qrator_cookies = None

    def _setup_session(self, qrator_data: dict, use_proxy: bool = True):
        """Initialize session with Qrator cookies."""
        self._qrator_cookies = qrator_data
        self.session = requests.Session()

        for name, value in qrator_data["cookies"].items():
            self.session.cookies.set(name, value, domain="berg.ru")

        self.session.headers.update({
            "User-Agent": qrator_data["user_agent"],
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "ru,en-US;q=0.9,en;q=0.8",
            "Accept-Encoding": "gzip, deflate, br",
            "Origin": "https://berg.ru",
            "Referer": "https://berg.ru/",
            "Connection": "keep-alive",
        })
        if use_proxy and self.proxy:
            self.session.proxies.update(self.proxy.proxies_dict)

    def init_qrator(self) -> bool:
        """Solve Qrator challenge via UC browser."""
        try:
            data = get_qrator_cookies(self.proxy)
            if "qrator_jsid" in data.get("cookies", {}):
                self._setup_session(data)
                return True
            self.log.warning("No qrator_jsid in cookies")
            return False
        except Exception as e:
            self.log.error(f"Qrator init failed: {e}")
            return False

    def login(self) -> bool:
        """Login to berg.ru using requests (Qrator must be solved first)."""
        for attempt in range(MAX_RETRIES):
            try:
                self.log.info(f"Login attempt {attempt + 1}")
                resp = self.session.get(LOGIN_URL, timeout=REQUEST_TIMEOUT)
                self.log.debug(f"GET /login: {resp.status_code}, url={resp.url[:60]}")

                if resp.status_code == 401 or "qrator" in resp.text[:500].lower():
                    self.log.warning("Qrator block on login, need re-init")
                    return False

                resp = self.session.post(
                    LOGIN_CHECK_URL,
                    data={
                        "_username": self.username,
                        "_password": self.password,
                        "_target_path": "/",
                    },
                    timeout=REQUEST_TIMEOUT,
                    allow_redirects=True,
                )

                cookies = self.session.cookies.get_dict()
                if "contract-id" in cookies and "/login" not in resp.url:
                    self.logged_in = True
                    self.log.info(f"Login OK (contract-id: {cookies.get('contract-id')})")
                    return True
                else:
                    self.log.warning(f"Login failed: url={resp.url[:60]}")

            except requests.exceptions.RequestException as e:
                self.log.warning(f"Login error: {e}")
                time.sleep(2 ** attempt)

        return False

    def full_init(self) -> bool:
        """Solve Qrator + Login."""
        if not self.init_qrator():
            return False
        return self.login()

    def search_article(self, article: str) -> list[dict] | None:
        """Search for an article, return list of offers or None on error."""
        if not self.logged_in:
            return None

        for attempt in range(MAX_RETRIES):
            try:
                resp = self.session.get(
                    SEARCH_URL,
                    params={"search": article},
                    timeout=REQUEST_TIMEOUT,
                    allow_redirects=True,
                )
                self.request_count += 1

                # Session expired
                if "/login" in resp.url:
                    self.log.warning("Session expired, re-login needed")
                    self.logged_in = False
                    if not self.login():
                        return None
                    continue

                # Qrator block
                if resp.status_code == 401 or (resp.status_code == 403 and "qrator" in resp.text[:500].lower()):
                    self.block_count += 1
                    self.log.warning(f"Qrator block for {article}")
                    # Try to re-solve Qrator
                    if not self.full_init():
                        return None
                    continue

                if resp.status_code == 404:
                    return []

                if resp.status_code != 200:
                    self.log.warning(f"HTTP {resp.status_code} for {article}")
                    time.sleep(DELAY_AFTER_ERROR)
                    continue

                return self._parse_search_results(resp.text, article)

            except requests.exceptions.RequestException as e:
                self.error_count += 1
                self.log.warning(f"Request error for {article} (attempt {attempt+1}): {e}")
                time.sleep(DELAY_AFTER_ERROR)

        return None

    def _parse_search_results(self, html: str, search_article: str) -> list[dict]:
        """Parse search results HTML."""
        soup = BeautifulSoup(html, "lxml")
        offers = []

        for card in soup.select("div.search_result__row"):
            prev_titles = card.find_all_previous("div", class_="block_title__header")
            is_analog = any("Аналоги" in t.get_text() for t in prev_titles)

            b = card.select_one("span.brand_name")
            brand = b.get_text(strip=True) if b else ""
            a = card.select_one("a.searchGroupLink")
            article = a.get_text(strip=True) if a else search_article
            d = card.select_one("a.part_description__link span.border")
            desc = d.get_text(strip=True) if d else ""

            for row in card.select("tr[data-row-id]"):
                price_input = row.select_one("input[name*=initPrice]")
                if not price_input:
                    continue
                try:
                    price = float(price_input["value"])
                except (ValueError, KeyError):
                    continue

                wh_tag = row.select_one("td.from_col")
                avail_tag = row.select_one("td.availability_col")
                date_tag = row.select_one("td.time_col span.date")

                quantity = 0
                if avail_tag:
                    digits = "".join(c for c in avail_tag.get_text(strip=True) if c.isdigit())
                    quantity = int(digits) if digits else 0

                offers.append({
                    "brand": brand,
                    "article": article,
                    "description": desc,
                    "price": price,
                    "warehouse": wh_tag.get_text(strip=True) if wh_tag else "",
                    "quantity": quantity,
                    "delivery_date": date_tag.get_text(strip=True) if date_tag else "",
                    "is_analog": is_analog,
                })

        return offers


# ─── Input CSV reader ─────────────────────────────────────────────────────────

@dataclass
class ParseItem:
    name: str
    oem: str


def read_input_csv(path: Path) -> list[ParseItem]:
    items = []
    seen_oems = set()
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.reader(f, delimiter=";")
        next(reader)
        for row in reader:
            if len(row) < 2:
                continue
            name, oem = row[0].strip(), row[1].strip()
            if not oem:
                continue
            if oem not in seen_oems:
                seen_oems.add(oem)
                items.append(ParseItem(name=name, oem=oem))
    return items


# ─── Main parser orchestrator ─────────────────────────────────────────────────

class BergParser:
    def __init__(self, num_workers: int = None, use_proxy: bool = False):
        self.username, self.password = load_credentials()
        self.proxies = load_proxies()
        self.use_proxy = use_proxy
        self.num_workers = num_workers or 1
        self.db = Database(DB_PATH)
        self.workers: list[BergWorker] = []
        self.start_time = None
        self._lock = threading.Lock()
        self._processed = 0

    def init_workers(self) -> int:
        """Create workers with Qrator bypass + login."""
        logger.info(f"Initializing {self.num_workers} workers...")

        # Get single Qrator session (shared cookies for direct IP)
        qrator_data = get_qrator_cookies(proxy=None)
        if "qrator_jsid" not in qrator_data.get("cookies", {}):
            logger.error("Failed to bypass Qrator")
            return 0

        # First worker logs in, subsequent workers copy the session cookies
        first_worker = BergWorker(0, None, self.username, self.password)
        first_worker._setup_session(qrator_data, use_proxy=False)
        if not first_worker.login():
            logger.error("First worker login failed")
            return 0
        self.workers.append(first_worker)
        logger.info("Worker 0 ready (primary)")

        # Clone session cookies for additional workers
        primary_cookies = first_worker.session.cookies.get_dict()
        for i in range(1, self.num_workers):
            worker = BergWorker(i, None, self.username, self.password)
            worker._setup_session(qrator_data, use_proxy=False)
            # Copy login cookies from primary worker
            for name, value in primary_cookies.items():
                worker.session.cookies.set(name, value, domain="berg.ru")
            worker.logged_in = True
            self.workers.append(worker)
            logger.info(f"Worker {i} ready (clone)")

        logger.info(f"{len(self.workers)}/{self.num_workers} workers ready")
        return len(self.workers)

    def _process_item(self, worker: BergWorker, item: ParseItem) -> bool:
        oem = item.oem
        name = item.name

        offers = worker.search_article(oem)

        if offers is None:
            self.db.log_parse(oem, name, "error", "Request failed after retries")
            return False

        if len(offers) == 0:
            self.db.log_parse(oem, name, "not_found", offers_count=0)
            with self._lock:
                self._processed += 1
            return True

        now = datetime.now().isoformat()
        search_link = f"https://berg.ru/search?search={oem}"

        db_offers = []
        for offer in offers:
            db_offers.append({
                "name": name,
                "shop_link": search_link,
                "oem": oem,
                "price": offer["price"],
                "brand": offer["brand"],
                "article": offer["article"],
                "description": offer["description"],
                "warehouse": offer["warehouse"],
                "quantity": offer["quantity"],
                "delivery_date": offer["delivery_date"],
                "is_analog": 1 if offer["is_analog"] else 0,
                "updated_at": now,
            })

        self.db.save_offers(db_offers)
        self.db.log_parse(oem, name, "success", offers_count=len(offers))

        with self._lock:
            self._processed += 1

        return True

    def process_batch(self, items: list[ParseItem], delay: float = DELAY_BETWEEN_REQUESTS) -> dict:
        if not self.workers:
            raise RuntimeError("No workers available")

        self._processed = 0
        batch_start = time.time()

        worker_queues: list[list[ParseItem]] = [[] for _ in self.workers]
        for i, item in enumerate(items):
            worker_queues[i % len(self.workers)].append(item)

        def worker_task(worker: BergWorker, queue: list[ParseItem]):
            results = {"success": 0, "not_found": 0, "error": 0}
            for idx, item in enumerate(queue):
                try:
                    ok = self._process_item(worker, item)
                    if ok:
                        results["success"] += 1
                    else:
                        results["error"] += 1
                except Exception as e:
                    worker.log.error(f"Error for {item.oem}: {e}")
                    self.db.log_parse(item.oem, item.name, "error", str(e))
                    results["error"] += 1

                # Log progress every 10 items
                if (idx + 1) % 10 == 0:
                    worker.log.info(f"Progress: {idx+1}/{len(queue)}")

                time.sleep(delay + random.uniform(0, 0.2))
            return results

        combined = {"success": 0, "not_found": 0, "error": 0}
        with ThreadPoolExecutor(max_workers=len(self.workers)) as executor:
            futures = {
                executor.submit(worker_task, w, q): w.worker_id
                for w, q in zip(self.workers, worker_queues)
            }
            for future in as_completed(futures):
                wid = futures[future]
                try:
                    result = future.result()
                    for k in combined:
                        combined[k] += result[k]
                except Exception as e:
                    logger.error(f"Worker {wid} crashed: {e}")

        elapsed = time.time() - batch_start
        rate = len(items) / elapsed if elapsed > 0 else 0
        logger.info(
            f"Batch done: {len(items)} items in {elapsed:.1f}s "
            f"({rate:.2f}/sec) | success={combined['success']} error={combined['error']}"
        )
        return combined

    def print_stats(self):
        stats = self.db.get_stats()
        logger.info(
            f"DB: processed={stats['total_processed']} "
            f"success={stats['success']} not_found={stats['not_found']} "
            f"errors={stats['errors']} offers={stats['total_offers']}"
        )
        return stats

    def run(self, items: list[ParseItem], batch_size: int = 100, delay: float = DELAY_BETWEEN_REQUESTS):
        completed = self.db.get_completed_oems()
        remaining = [item for item in items if item.oem not in completed]
        logger.info(f"Total: {len(items)}, done: {len(completed)}, remaining: {len(remaining)}")

        if not remaining:
            logger.info("All items already processed!")
            return

        total_batches = (len(remaining) + batch_size - 1) // batch_size
        overall_start = time.time()

        for batch_num in range(total_batches):
            start_idx = batch_num * batch_size
            end_idx = min(start_idx + batch_size, len(remaining))
            batch = remaining[start_idx:end_idx]

            logger.info(f"=== Batch {batch_num + 1}/{total_batches} ({len(batch)} items) ===")
            self.process_batch(batch, delay=delay)

            elapsed = time.time() - overall_start
            done_total = len(completed) + end_idx
            rate = end_idx / elapsed if elapsed > 0 else 0
            eta = (len(remaining) - end_idx) / rate if rate > 0 else 0
            logger.info(
                f"Progress: {done_total}/{len(items)} ({100*done_total/len(items):.1f}%) | "
                f"Rate: {rate:.2f}/sec | ETA: {eta/3600:.1f}h"
            )
            self.print_stats()


# ─── CLI ──────────────────────────────────────────────────────────────────────

def main():
    import argparse
    parser = argparse.ArgumentParser(description="Berg.ru price parser")
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--delay", type=float, default=1.0)
    parser.add_argument("--workers", type=int, default=None)
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--test", type=int, default=None)
    parser.add_argument("--stats", action="store_true")
    parser.add_argument("--use-proxy", action="store_true")
    args = parser.parse_args()

    if args.stats:
        db = Database(DB_PATH)
        print(json.dumps(db.get_stats(), indent=2))
        return

    items = read_input_csv(INPUT_CSV)
    logger.info(f"Loaded {len(items)} unique items from CSV")

    if args.test:
        items = items[:args.test]
        logger.info(f"Test mode: {args.test} items")
    if args.limit:
        items = items[:args.limit]

    bp = BergParser(num_workers=args.workers or 1, use_proxy=args.use_proxy)
    logged_in = bp.init_workers()
    if logged_in == 0:
        logger.error("No workers initialized, aborting")
        sys.exit(1)

    bp.run(items, batch_size=args.batch_size, delay=args.delay)
    bp.print_stats()
    logger.info("Done!")


if __name__ == "__main__":
    main()
