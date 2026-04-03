#!/usr/bin/env python3
"""
Hybrid parser launcher: runs direct + proxy workers in parallel.
Splits work 30% direct / 70% proxy (proxy has more workers).
"""

import csv
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

DB_PATH = "uniqom.db"
INPUT_CSV = "input/competitors_anlalysis.csv"
PROXY_CONF = "proxy.conf"

def get_all_items():
    items = []
    with open(INPUT_CSV, newline="", encoding="utf-8") as f:
        reader = csv.reader(f, delimiter=";")
        next(reader)
        for row in reader:
            if len(row) >= 2 and row[1].strip():
                items.append(row[1].strip())
    return items

def get_completed():
    if not os.path.exists(DB_PATH):
        return set()
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.execute("SELECT DISTINCT oem FROM parse_log WHERE status IN ('success', 'not_found')")
    done = {row[0] for row in cursor}
    conn.close()
    return done

def main():
    all_oems = get_all_items()
    done = get_completed()
    remaining = [o for o in all_oems if o not in done]

    print(f"Total: {len(all_oems)}, Done: {len(done)}, Remaining: {len(remaining)}")

    if not remaining:
        print("All done!")
        return

    # Split: 30% for direct (fast but limited concurrency), 70% for proxy workers
    split_point = len(remaining) * 30 // 100
    direct_items = remaining[:split_point]
    proxy_items = remaining[split_point:]

    # Write temporary CSVs
    Path("input").mkdir(exist_ok=True)

    # Create OEM-to-name mapping
    name_map = {}
    with open(INPUT_CSV, newline="", encoding="utf-8") as f:
        reader = csv.reader(f, delimiter=";")
        next(reader)
        for row in reader:
            if len(row) >= 2 and row[1].strip():
                name_map[row[1].strip()] = row[0].strip()

    def write_csv(filepath, oems):
        with open(filepath, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f, delimiter=";")
            writer.writerow(["name", "oem"])
            for oem in oems:
                writer.writerow([name_map.get(oem, ""), oem])

    write_csv("input/direct_batch.csv", direct_items)
    write_csv("input/proxy_batch.csv", proxy_items)

    print(f"Direct batch: {len(direct_items)} items")
    print(f"Proxy batch: {len(proxy_items)} items")

    # Launch two parser processes
    env = os.environ.copy()

    # Process 1: Direct (no proxy), 5 workers
    cmd_direct = [
        sys.executable, "parser_uniqom.py",
        "--workers", "5",
        "--delay", "0.1",
        "--batch-size", "5000",
        "--no-proxy",
    ]

    # Process 2: With proxies, 17 workers (one per working proxy)
    cmd_proxy = [
        sys.executable, "parser_uniqom.py",
        "--workers", "17",
        "--delay", "0.05",
        "--batch-size", "10000",
    ]

    print(f"\nStarting direct process: {' '.join(cmd_direct)}")
    p_direct = subprocess.Popen(
        cmd_direct, env=env,
        stdout=open("/tmp/parser_direct.log", "w"),
        stderr=subprocess.STDOUT,
    )

    print(f"Starting proxy process: {' '.join(cmd_proxy)}")
    p_proxy = subprocess.Popen(
        cmd_proxy, env=env,
        stdout=open("/tmp/parser_proxy.log", "w"),
        stderr=subprocess.STDOUT,
    )

    print(f"\nDirect PID: {p_direct.pid}")
    print(f"Proxy PID: {p_proxy.pid}")

    # Monitor progress
    print("\n=== Monitoring (Ctrl+C to stop monitoring, parsers continue) ===")
    try:
        while p_direct.poll() is None or p_proxy.poll() is None:
            time.sleep(60)

            conn = sqlite3.connect(DB_PATH, timeout=10)
            total = conn.execute("SELECT COUNT(DISTINCT oem) FROM parse_log").fetchone()[0]
            arts = conn.execute("SELECT COUNT(*) FROM artifacts").fetchone()[0]
            statuses = dict(conn.execute("SELECT status, COUNT(*) FROM parse_log GROUP BY status").fetchall())

            # Rate from recent entries
            recent = conn.execute("""SELECT COUNT(*) FROM parse_log
                WHERE created_at > datetime('now', '-1 minutes')""").fetchone()[0]
            rate = recent / 60
            eta = (len(all_oems) - total) / rate / 3600 if rate > 0 else 0

            conn.close()

            print(f"[{time.strftime('%H:%M:%S')}] {total}/{len(all_oems)} | "
                  f"{rate:.2f}/s | ETA: {eta:.1f}h | "
                  f"OK:{statuses.get('success',0)} NF:{statuses.get('not_found',0)} "
                  f"E:{statuses.get('error',0)} FB:{statuses.get('filtered_fallback',0)} | "
                  f"Arts:{arts}")
    except KeyboardInterrupt:
        print("\nMonitoring stopped. Parsers still running.")

    # Wait for completion
    p_direct.wait()
    p_proxy.wait()
    print(f"\nDirect exit: {p_direct.returncode}")
    print(f"Proxy exit: {p_proxy.returncode}")


if __name__ == "__main__":
    main()
