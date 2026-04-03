"""
Rossko.ru price parser — browser-based version.
Uses undetected-chromedriver + JS fetch to bypass Qrator.
"""

import csv
import json
import logging
import os
import queue
import re
import sqlite3
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from threading import Lock, Thread

import undetected_chromedriver as uc

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
LOG_DIR = Path("logs")
LOG_DIR.mkdir(exist_ok=True)

log_file = LOG_DIR / f"parser_browser_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(log_file, encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)
logger = logging.getLogger("rossko_browser")

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
ROSSKO_LOGIN = os.environ.get("ROSSKO_LOGIN", "angapova.m@autoleader1.ru")
ROSSKO_PASSWORD = os.environ.get("ROSSKO_PASSWORD", "autoleader1")
ROSSKO_SUBDOMAIN = os.environ.get("ROSSKO_SUBDOMEN", "ulan-ude")
BASE_URL = f"https://{ROSSKO_SUBDOMAIN}.rossko.ru"

DB_PATH = Path("tiguar_prices.db")
CSV_PATH = Path("input/TiguarAnalogies.brendtable.csv")
SKIP_DB_PATH = Path("rossko_prices.db")


# ---------------------------------------------------------------------------
# OEM normalization
# ---------------------------------------------------------------------------

def normalize_oem(oem: str) -> str:
    return re.sub(r'[^a-z0-9]', '', oem.lower())


# ---------------------------------------------------------------------------
# DB Writer (thread-safe)
# ---------------------------------------------------------------------------

class DBWriter:
    def __init__(self, db_path: Path):
        self.db_path = db_path
        self._queue: queue.Queue = queue.Queue()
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
                if item is None:
                    break
                batch.append(item)
                while not self._queue.empty() and len(batch) < 100:
                    item = self._queue.get_nowait()
                    if item is None:
                        self._flush(conn, batch)
                        conn.close()
                        return
                    batch.append(item)
                self._flush(conn, batch)
                batch = []
            except queue.Empty:
                if batch:
                    self._flush(conn, batch)
                    batch = []

    def _flush(self, conn, batch):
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

    def save_artifact(self, oem, offer):
        self._queue.put(("artifact", (
            offer["name"],
            f"https://{ROSSKO_SUBDOMAIN}.rossko.ru/search?text={oem}",
            oem,
            offer["price"],
            datetime.now().isoformat(),
        )))

    def log_parsed(self, oem, status, count=0):
        self._queue.put(("log", (oem, status, count, datetime.now().isoformat())))

    def get_already_parsed(self) -> set[str]:
        conn = sqlite3.connect(str(self.db_path))
        oems = {r[0] for r in conn.execute("SELECT oem FROM parse_log")}
        conn.close()
        return oems

    def close(self):
        self._queue.put(None)
        self._thread.join(timeout=30)


def load_skip_oems(db_path: Path) -> set[str]:
    if not db_path.exists():
        return set()
    conn = sqlite3.connect(str(db_path))
    oems = {r[0] for r in conn.execute("SELECT oem FROM parse_log")}
    conn.close()
    return oems


# ---------------------------------------------------------------------------
# Browser-based search
# ---------------------------------------------------------------------------

class BrowserSearcher:
    """Uses undetected-chromedriver + JS fetch to search rossko.ru."""

    def __init__(self):
        self.driver = None
        self.xvfb = None
        self.auth_token = ""
        self.address_guid = ""

    def start(self):
        self.xvfb = subprocess.Popen(
            ['Xvfb', ':99', '-screen', '0', '1920x1080x24'],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        os.environ['DISPLAY'] = ':99'
        time.sleep(2)

        options = uc.ChromeOptions()
        options.add_argument('--no-sandbox')
        options.add_argument('--disable-dev-shm-usage')
        self.driver = uc.Chrome(options=options, version_main=146)
        self.driver.set_script_timeout(30)
        logger.info("Browser started")

    def login(self) -> bool:
        self.driver.get(BASE_URL)
        time.sleep(3)

        for c in self.driver.get_cookies():
            if c['name'] == 'auth':
                self.auth_token = c['value']

        if not self.auth_token:
            logger.error("No auth cookie after loading main page")
            return False

        logger.info(f"Logged in, auth: {self.auth_token[:20]}...")

        # Use known address GUID for ulan-ude
        self.address_guid = "d0ef8f68-c4ab-df70-02a8-662bf53ffb59"
        logger.info(f"Address GUID: {self.address_guid}")
        return True

    def search(self, article: str) -> dict:
        """Search via JS fetch. Returns parsed JSON or empty dict."""
        results = self.search_batch([article])
        return results.get(article, {})

    def search_batch(self, articles: list[str]) -> dict[str, dict]:
        """Search multiple articles in parallel via Promise.all. Returns {article: data}."""
        if not articles:
            return {}

        # Build JS for parallel fetches
        fetches = []
        for art in articles:
            fetches.append(f"""
            fetch('https://searchresult.rossko.ru/api/Search?' + new URLSearchParams({{
                searchString: {json.dumps(art)},
                CurrencyCode: '643',
                isFullTextSearch: 'false',
                addressGuid: '{self.address_guid}',
                deliveryType: '000000001',
                tariffTimings: 'true',
                newCart: 'true'
            }}), {{
                headers: {{
                    'authorization-session': '{self.auth_token}',
                    'authorization-domain': '{BASE_URL}'
                }}
            }}).then(r => r.text()).then(t => ({{article: {json.dumps(art)}, data: t}}))
              .catch(e => ({{article: {json.dumps(art)}, data: 'FETCH_ERROR:' + e.message}}))
            """)

        js = f"""
        var callback = arguments[arguments.length - 1];
        Promise.all([{','.join(fetches)}]).then(results => callback(JSON.stringify(results)));
        """

        try:
            self.driver.set_script_timeout(60)
            raw = self.driver.execute_async_script(js)
            results_list = json.loads(raw)
            out = {}
            for item in results_list:
                art = item["article"]
                data_str = item["data"]
                if data_str.startswith("FETCH_ERROR:"):
                    logger.warning(f"Fetch error for '{art}': {data_str}")
                    out[art] = {}
                else:
                    try:
                        out[art] = json.loads(data_str)
                    except json.JSONDecodeError:
                        logger.warning(f"Invalid JSON for '{art}', len={len(data_str)}")
                        out[art] = {}
            return out
        except Exception as e:
            logger.error(f"Batch search error: {e}")
            return {art: {} for art in articles}

    def stop(self):
        if self.driver:
            self.driver.quit()
        if self.xvfb:
            self.xvfb.terminate()


# ---------------------------------------------------------------------------
# Filtering
# ---------------------------------------------------------------------------

def filter_offers(data: dict, oem: str) -> tuple[list[dict], list[dict]]:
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

            normalized_article = normalize_oem(offer["article"])
            if normalized_oem in normalized_article or normalized_article in normalized_oem:
                matched.append(offer)

    return matched, all_offers


# ---------------------------------------------------------------------------
# CSV reader
# ---------------------------------------------------------------------------

def read_oem_codes(csv_path: Path, oem_col=1, name_col=0) -> list[tuple[str, str]]:
    items = []
    seen = set()
    with open(csv_path, newline="", encoding="utf-8-sig") as f:
        reader = csv.reader(f, delimiter=";")
        header = next(reader)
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


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    import argparse
    parser = argparse.ArgumentParser(description="Rossko browser parser")
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--delay", type=float, default=0.3, help="Delay between requests")
    parser.add_argument("--batch-size", type=int, default=2000)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--csv", type=str, default=str(CSV_PATH))
    parser.add_argument("--db", type=str, default=str(DB_PATH))
    parser.add_argument("--oem-col", type=int, default=1)
    parser.add_argument("--name-col", type=int, default=2)
    parser.add_argument("--skip-db", type=str, default=str(SKIP_DB_PATH))
    args = parser.parse_args()

    csv_path = Path(args.csv)
    db_path = Path(args.db)

    logger.info("Starting Rossko browser parser")

    # Initialize DB
    db = DBWriter(db_path)

    # Read CSV
    all_items = read_oem_codes(csv_path, oem_col=args.oem_col, name_col=args.name_col)
    logger.info(f"Loaded {len(all_items)} unique OEM codes")

    # Skip OEMs from another DB
    if args.skip_db:
        skip_oems = load_skip_oems(Path(args.skip_db))
        before = len(all_items)
        all_items = [(n, o) for n, o in all_items if o not in skip_oems]
        logger.info(f"Skip-db: removed {before - len(all_items)}, {len(all_items)} remaining")

    # Resume
    if args.resume:
        already = db.get_already_parsed()
        before = len(all_items)
        all_items = [(n, o) for n, o in all_items if o not in already]
        logger.info(f"Resume: skipping {before - len(all_items)}, {len(all_items)} remaining")

    if args.offset:
        all_items = all_items[args.offset:]
    if args.limit:
        all_items = all_items[:args.limit]

    logger.info(f"Will parse {len(all_items)} items")
    if not all_items:
        logger.info("Nothing to parse!")
        return

    # Start browser
    browser = BrowserSearcher()
    browser.start()
    if not browser.login():
        logger.error("Login failed!")
        browser.stop()
        sys.exit(1)

    # Parse in mini-batches (parallel JS fetches)
    FETCH_BATCH = 10  # Number of parallel fetches per browser call
    stats = {"matched": 0, "fallback": 0, "no_results": 0, "no_priced_offers": 0, "errors": 0}
    total = len(all_items)
    start_time = time.time()
    error_streak = 0
    processed = 0

    for batch_start in range(0, total, FETCH_BATCH):
        batch = all_items[batch_start:batch_start + FETCH_BATCH]
        oem_list = [oem for _, oem in batch]
        name_map = {oem: name for name, oem in batch}

        try:
            results = browser.search_batch(oem_list)
            error_streak = 0
        except Exception as e:
            logger.error(f"Batch error: {e}")
            error_streak += 1
            for oem in oem_list:
                stats["errors"] += 1
                db.log_parsed(oem, "error")
            if error_streak >= 3:
                logger.warning("Too many errors, restarting browser...")
                browser.stop()
                time.sleep(10)
                browser = BrowserSearcher()
                browser.start()
                browser.login()
                error_streak = 0
            processed += len(batch)
            continue

        for oem in oem_list:
            data = results.get(oem, {})
            if not data or data.get("errorFlag"):
                stats["no_results"] += 1
                db.log_parsed(oem, "no_results")
            else:
                matched, all_offers = filter_offers(data, oem)
                if matched:
                    best = min(matched, key=lambda o: o["price"])
                    db.save_artifact(oem, best)
                    db.log_parsed(oem, "matched", len(matched))
                    stats["matched"] += 1
                elif all_offers:
                    first = all_offers[0]
                    logger.warning(
                        f"OEM '{oem}': {len(all_offers)} offers, none matched. "
                        f"First: {first['brand']} {first['article']} {first['price']}"
                    )
                    db.save_artifact(oem, first)
                    db.log_parsed(oem, "fallback", len(all_offers))
                    stats["fallback"] += 1
                else:
                    db.log_parsed(oem, "no_priced_offers")
                    stats["no_priced_offers"] += 1

        processed += len(batch)

        # Progress
        if processed % 50 < FETCH_BATCH or processed >= total:
            elapsed = time.time() - start_time
            rate = processed / elapsed if elapsed > 0 else 0
            eta_h = (total - processed) / rate / 3600 if rate > 0 else 0
            logger.info(
                f"[{processed}/{total}] rate={rate:.2f}/s ETA={eta_h:.1f}h | "
                f"matched={stats['matched']} fallback={stats['fallback']} "
                f"no_results={stats['no_results']} errors={stats['errors']}"
            )

        time.sleep(args.delay)

        # Re-login every 5000 items
        if processed % 5000 < FETCH_BATCH and processed > 0:
            logger.info("Periodic re-login...")
            browser.driver.get(BASE_URL)
            time.sleep(3)
            for c in browser.driver.get_cookies():
                if c['name'] == 'auth':
                    browser.auth_token = c['value']
            logger.info(f"Re-login done, auth: {browser.auth_token[:20]}...")

    # Done
    browser.stop()
    db.close()

    total_parsed = sum(stats.values())
    logger.info(f"\n{'='*60}")
    logger.info(f"FINAL SUMMARY")
    logger.info(f"Total processed: {total_parsed}")
    for k, v in stats.items():
        pct = (v / total_parsed * 100) if total_parsed > 0 else 0
        logger.info(f"  {k}: {v} ({pct:.1f}%)")
    logger.info(f"{'='*60}")


if __name__ == "__main__":
    main()
