#!/usr/bin/env python3
"""Runner for TiguarAnalogies parsing — uses parser_mx module with custom paths."""

import sys
import time
from pathlib import Path

# Patch the module-level config BEFORE importing the heavy logic
import parser_mx

# New DB for Tiguar results
NEW_DB = Path(__file__).parent / "mx_tiguar_results.db"
NEW_CSV = Path(__file__).parent / "input" / "TiguarAnalogies.brendtable.csv"

parser_mx.DB_PATH = NEW_DB
parser_mx.CSV_PATH = NEW_CSV

WORKING_PROXY_CONF = Path(__file__).parent / "proxy_working.conf"
parser_mx.PROXY_CONF = WORKING_PROXY_CONF

from parser_mx import (
    init_db, load_oems, get_completed_oems, load_proxies,
    run_batch, run_multi_proxy, MxGroupClient, logger,
    DELAY_BETWEEN_REQUESTS,
)


def main():
    import argparse

    p = argparse.ArgumentParser(description="Tiguar MXGroup parser")
    p.add_argument("--limit", type=int, default=0, help="Limit OEMs (0=all)")
    p.add_argument("--batch-size", type=int, default=20, help="Batch size")
    p.add_argument("--workers-per-proxy", type=int, default=3, help="Workers per proxy")
    p.add_argument("--delay", type=float, default=DELAY_BETWEEN_REQUESTS)
    p.add_argument("--max-proxies", type=int, default=5)
    p.add_argument("--no-proxy", action="store_true")
    args = p.parse_args()

    logger.info("=== Tiguar MXGroup Parser starting ===")
    logger.info(f"DB: {NEW_DB}")
    logger.info(f"CSV: {NEW_CSV}")

    init_db(NEW_DB)

    all_oems = load_oems(NEW_CSV)
    logger.info(f"Total unique OEMs: {len(all_oems)}")

    completed_oems = get_completed_oems(NEW_DB)
    remaining = [o for o in all_oems if o not in completed_oems]
    logger.info(f"Already parsed: {len(completed_oems)} | Remaining: {len(remaining)}")

    if args.limit > 0:
        remaining = remaining[:args.limit]
        logger.info(f"Limited to: {len(remaining)}")

    if not remaining:
        logger.info("Nothing to parse!")
        return

    proxies = []
    if not args.no_proxy:
        proxies = load_proxies(WORKING_PROXY_CONF)
        if args.max_proxies > 0:
            proxies = proxies[:args.max_proxies]
        logger.info(f"Loaded {len(proxies)} proxies")

    total_start = time.time()

    if args.no_proxy:
        client = MxGroupClient()
        if not client.login():
            logger.error("Login failed")
            return
        for i in range(0, len(remaining), args.batch_size):
            batch = remaining[i:i + args.batch_size]
            logger.info(f"\nBatch: {len(batch)} (progress: {i}/{len(remaining)})")
            run_batch(batch, client, NEW_DB, workers=args.workers_per_proxy * 5, delay=args.delay)
    else:
        total_processed = 0
        for i in range(0, len(remaining), args.batch_size):
            batch = remaining[i:i + args.batch_size]
            logger.info(f"\n{'='*60}\nBatch: {len(batch)} (progress: {i}/{len(remaining)})\n{'='*60}")
            stats = run_multi_proxy(batch, proxies, NEW_DB,
                                    workers_per_proxy=args.workers_per_proxy, delay=args.delay)
            total_processed += stats["total"]

            elapsed = time.time() - total_start
            rate = total_processed / elapsed if elapsed > 0 else 0
            rem_count = len(remaining) - total_processed
            eta_h = (rem_count / rate / 3600) if rate > 0 else 0
            logger.info(
                f"\n--- Overall: {total_processed}/{len(remaining)} "
                f"({total_processed/len(remaining)*100:.1f}%) | "
                f"Rate: {rate:.2f}/s | ETA: {eta_h:.1f}h ---"
            )

    elapsed = time.time() - total_start
    logger.info(f"\n{'='*60}\n=== FINISHED === Total: {elapsed/3600:.2f}h\n{'='*60}")


if __name__ == "__main__":
    main()
