#!/usr/bin/env python3
"""
Runner for TiguarAnalogies parsing on berg.ru.
Reads OEMs from input/TiguarAnalogies.brendtable.csv (column 'oem'),
saves results to tiguar_berg_results.db.
"""

import csv
import sys
import time
import logging
from pathlib import Path
from datetime import datetime

# Patch berg_parser module-level constants before importing the class
import berg_parser

BASE_DIR = Path(__file__).parent
NEW_DB_PATH = BASE_DIR / "tiguar_berg_results.db"
INPUT_CSV = BASE_DIR / "input" / "TiguarAnalogies.brendtable.csv"

# Override DB path
berg_parser.DB_PATH = NEW_DB_PATH

from berg_parser import (
    BergParser, Database, ParseItem, setup_logging, logger
)


def read_tiguar_csv(path: Path) -> list[ParseItem]:
    """Read TiguarAnalogies CSV: origin_oem;oem;brend -> ParseItem(name=origin_oem, oem=oem)"""
    items = []
    seen_oems = set()
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.reader(f, delimiter=";")
        header = next(reader)
        logger.info(f"CSV header: {header}")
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


def main():
    import argparse
    parser = argparse.ArgumentParser(description="Tiguar Berg parser runner")
    parser.add_argument("--batch-size", type=int, default=20)
    parser.add_argument("--delay", type=float, default=1.0)
    parser.add_argument("--workers", type=int, default=1)
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--test", type=int, default=None)
    parser.add_argument("--stats", action="store_true")
    args = parser.parse_args()

    if args.stats:
        db = Database(NEW_DB_PATH)
        import json
        print(json.dumps(db.get_stats(), indent=2))
        return

    items = read_tiguar_csv(INPUT_CSV)
    logger.info(f"Loaded {len(items)} unique OEMs from Tiguar CSV")

    if args.test:
        items = items[:args.test]
        logger.info(f"Test mode: {args.test} items")
    if args.limit:
        items = items[:args.limit]

    bp = BergParser(num_workers=args.workers)
    # Force the DB to use the new path
    bp.db = Database(NEW_DB_PATH)

    logged_in = bp.init_workers()
    if logged_in == 0:
        logger.error("No workers initialized, aborting")
        sys.exit(1)

    bp.run(items, batch_size=args.batch_size, delay=args.delay)
    bp.print_stats()
    logger.info("Done!")


if __name__ == "__main__":
    main()
