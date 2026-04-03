#!/usr/bin/env python3
"""
Generate JSONL comparing our prices with competitor offers.

Usage:
    python prepare_versus_data.py merged.db prices.csv
    python prepare_versus_data.py merged.db prices.csv -o result.jsonl --necessary-info updated_at,brand

Input CSV format (semicolon-separated):
    name;oem;our_price

Output JSONL format (one JSON object per line):
    {"name": "...", "oem": "...", "our_price": 123.0, "offers": {
        "berg": {"competitor_price": 100.0},
        "rosko": {"competitor_price": 110.0, "brand": "..."}
    }}

When multiple offers exist from one competitor for the same OEM,
the offer with the lowest price is used.
"""

import argparse
import csv
import json
import sqlite3
import sys
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(
        description="Generate JSONL with competitor price comparison"
    )
    parser.add_argument("database", help="Path to merged SQLite database")
    parser.add_argument("csv_file", help="CSV file (semicolon-separated): name;oem;our_price")
    parser.add_argument("-o", "--output", default="versus_data.jsonl",
                        help="Output JSONL file path (default: versus_data.jsonl)")
    parser.add_argument("--necessary-info", default="",
                        help="Comma-separated extra DB columns to include per offer "
                             "(e.g. updated_at,brand). Default: only competitor_price")

    args = parser.parse_args()

    if not Path(args.database).exists():
        print(f"Error: database not found: {args.database}", file=sys.stderr)
        sys.exit(1)
    if not Path(args.csv_file).exists():
        print(f"Error: CSV file not found: {args.csv_file}", file=sys.stderr)
        sys.exit(1)

    extra_cols = [c.strip() for c in args.necessary_info.split(",") if c.strip()]

    conn = sqlite3.connect(args.database)
    conn.row_factory = sqlite3.Row

    # Validate requested columns
    available = {r[1] for r in conn.execute("PRAGMA table_info(artifacts)").fetchall()}
    valid_extra = [c for c in extra_cols if c in available]
    invalid = [c for c in extra_cols if c not in available]
    if invalid:
        print(f"Warning: columns not found in DB: {invalid}. "
              f"Available: {sorted(available)}", file=sys.stderr)

    # Read CSV
    items = []
    with open(args.csv_file, "r", encoding="utf-8") as f:
        reader = csv.reader(f, delimiter=";")
        for row in reader:
            if len(row) < 3:
                continue
            name, oem, our_price = row[0], row[1], row[2]
            # Skip header row
            if name.strip().lower() == "name" and oem.strip().lower() == "oem":
                continue
            items.append((name.strip(), oem.strip(), our_price.strip()))

    # Build query
    select_fields = ["competitor_name", "price"] + valid_extra
    query = f"SELECT {', '.join(select_fields)} FROM artifacts WHERE oem = ? ORDER BY price ASC"

    count = 0
    with open(args.output, "w", encoding="utf-8") as out:
        for name, oem, our_price_str in items:
            try:
                our_price = float(our_price_str)
            except ValueError:
                our_price = our_price_str

            rows = conn.execute(query, (oem,)).fetchall()

            # Group by competitor, keep the lowest-price offer
            offers: dict[str, dict] = {}
            for row in rows:
                comp = row["competitor_name"]
                price = row["price"]
                if comp not in offers or price < offers[comp]["competitor_price"]:
                    offer = {"competitor_price": price}
                    for col in valid_extra:
                        val = row[col]
                        offer[col] = val
                    offers[comp] = offer

            record = {
                "name": name,
                "oem": oem,
                "our_price": our_price,
                "offers": offers,
            }
            out.write(json.dumps(record, ensure_ascii=False) + "\n")
            count += 1

    conn.close()
    print(f"Generated {count} records -> {args.output}")


if __name__ == "__main__":
    main()
