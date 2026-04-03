#!/usr/bin/env python3
"""
Rotating session runner for TiguarAnalogies parsing.
Restarts with fresh Qrator session every CHUNK_SIZE items to avoid throttling.
"""

import csv
import sys
import time
import logging
import subprocess
from pathlib import Path
from datetime import datetime

import berg_parser

BASE_DIR = Path(__file__).parent
NEW_DB_PATH = BASE_DIR / "tiguar_berg_results.db"
INPUT_CSV = BASE_DIR / "input" / "TiguarAnalogies.brendtable.csv"

# Override DB path
berg_parser.DB_PATH = NEW_DB_PATH

from berg_parser import (
    BergParser, Database, ParseItem, logger
)


def read_tiguar_csv(path: Path) -> list[ParseItem]:
    items = []
    seen_oems = set()
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.reader(f, delimiter=";")
        next(reader)
        for row in reader:
            if len(row) < 2:
                continue
            origin_oem = row[0].strip()
            oem = row[1].strip()
            if not oem:
                continue
            if oem not in seen_oems:
                seen_oems.add(oem)
                items.append(ParseItem(name=origin_oem, oem=oem))
    return items


def run_chunk(items: list[ParseItem], batch_size: int, delay: float, workers: int) -> dict:
    """Run a single chunk with fresh Qrator session."""
    bp = BergParser(num_workers=workers)
    bp.db = Database(NEW_DB_PATH)

    logged_in = bp.init_workers()
    if logged_in == 0:
        logger.error("No workers initialized")
        return {"success": 0, "error": 0}

    bp.run(items, batch_size=batch_size, delay=delay)
    return bp.print_stats()


def main():
    CHUNK_SIZE = 3000  # Restart session every N items
    BATCH_SIZE = 500
    DELAY = 0.1
    WORKERS = 4

    all_items = read_tiguar_csv(INPUT_CSV)
    logger.info(f"Total unique OEMs: {len(all_items)}")

    db = Database(NEW_DB_PATH)
    overall_start = time.time()

    while True:
        completed = db.get_completed_oems()
        remaining = [item for item in all_items if item.oem not in completed]

        if not remaining:
            logger.info("ALL DONE!")
            break

        elapsed = time.time() - overall_start
        rate = (len(all_items) - len(remaining)) / elapsed if elapsed > 1 else 0
        eta = len(remaining) / rate / 3600 if rate > 0 else 999

        logger.info(f"=== SESSION RESTART === Done: {len(all_items)-len(remaining)}/{len(all_items)} "
                     f"Remaining: {len(remaining)} | Rate: {rate:.2f}/sec | ETA: {eta:.1f}h")

        # Take next chunk
        chunk = remaining[:CHUNK_SIZE]

        try:
            run_chunk(chunk, BATCH_SIZE, DELAY, WORKERS)
        except Exception as e:
            logger.error(f"Chunk failed: {e}")
            time.sleep(10)
            continue

        # Brief pause between sessions
        logger.info("Session pause (5s)...")
        time.sleep(5)

    final_stats = db.get_stats()
    total_time = time.time() - overall_start
    logger.info(f"=== COMPLETE === Total time: {total_time/3600:.1f}h | "
                f"Processed: {final_stats['total_processed']} | "
                f"Artifacts: {final_stats['total_offers']}")


if __name__ == "__main__":
    main()
