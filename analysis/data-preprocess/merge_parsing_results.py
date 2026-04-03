#!/usr/bin/env python3
"""
Merge multiple competitor parsing result databases into one unified SQLite database.

Usage:
    python merge_parsing_results.py path/to/first.db competitor1 path/to/second.db competitor2 ...
    python merge_parsing_results.py -o merged.db first.db berg second.db rosko
"""

import argparse
import sqlite3
import sys
from pathlib import Path


def get_artifacts_columns(db_path: str) -> list[tuple[str, str]]:
    """Return [(col_name, col_type), ...] from artifacts table, excluding 'id'."""
    conn = sqlite3.connect(db_path)
    rows = conn.execute("PRAGMA table_info(artifacts)").fetchall()
    conn.close()
    # PRAGMA table_info returns: cid, name, type, notnull, dflt_value, pk
    return [(r[1], r[2]) for r in rows if r[1] != "id"]


def merge_databases(pairs: list[tuple[str, str]], output_path: str):
    all_columns: dict[str, str] = {}  # name -> type
    db_columns: dict[str, list[str]] = {}  # db_path -> [col_names]

    for db_path, _ in pairs:
        cols = get_artifacts_columns(db_path)
        names = []
        for name, dtype in cols:
            names.append(name)
            if name not in all_columns:
                all_columns[name] = dtype
        db_columns[db_path] = names

    # Order columns: known common first, then extras alphabetically
    priority = [
        "name", "shop_link", "oem", "price", "brand", "article",
        "description", "warehouse", "quantity", "updated_at",
    ]
    ordered = [c for c in priority if c in all_columns]
    for c in sorted(all_columns):
        if c not in ordered:
            ordered.append(c)

    # Create output database
    out = sqlite3.connect(output_path)
    out.execute("DROP TABLE IF EXISTS artifacts")

    col_defs = ["id INTEGER PRIMARY KEY AUTOINCREMENT", "competitor_name TEXT NOT NULL"]
    for col in ordered:
        col_defs.append(f"{col} {all_columns[col]}")
    out.execute(f"CREATE TABLE artifacts ({', '.join(col_defs)})")
    out.execute("CREATE INDEX idx_artifacts_oem ON artifacts(oem)")
    out.execute("CREATE INDEX idx_artifacts_competitor ON artifacts(competitor_name)")

    insert_cols = ["competitor_name"] + ordered
    placeholders = ", ".join(["?"] * len(insert_cols))
    insert_sql = f"INSERT INTO artifacts ({', '.join(insert_cols)}) VALUES ({placeholders})"

    # Copy data from each source
    for db_path, competitor_name in pairs:
        src = sqlite3.connect(db_path)
        src_cols = db_columns[db_path]
        src_select = [c for c in ordered if c in src_cols]
        rows = src.execute(f"SELECT {', '.join(src_select)} FROM artifacts").fetchall()
        src.close()

        src_index = {c: i for i, c in enumerate(src_select)}
        batch = []
        for row in rows:
            values = [competitor_name]
            for col in ordered:
                values.append(row[src_index[col]] if col in src_index else None)
            batch.append(values)

        out.executemany(insert_sql, batch)
        out.commit()
        print(f"  {competitor_name}: {len(batch)} rows from {db_path}")

    total = out.execute("SELECT COUNT(*) FROM artifacts").fetchone()[0]
    out.close()
    print(f"\nTotal: {total} rows -> {output_path}")
    print(f"Columns: competitor_name, {', '.join(ordered)}")


def main():
    parser = argparse.ArgumentParser(
        description="Merge competitor parsing results into one database"
    )
    parser.add_argument(
        "pairs", nargs="+", metavar="ARG",
        help="Pairs of: db_path competitor_name",
    )
    parser.add_argument("-o", "--output", default="merged_results.db",
                        help="Output database path (default: merged_results.db)")

    args = parser.parse_args()

    if len(args.pairs) % 2 != 0:
        print("Error: arguments must be pairs of db_path and competitor_name",
              file=sys.stderr)
        sys.exit(1)

    pairs = []
    for i in range(0, len(args.pairs), 2):
        db_path = args.pairs[i]
        name = args.pairs[i + 1]
        if not Path(db_path).exists():
            print(f"Error: database not found: {db_path}", file=sys.stderr)
            sys.exit(1)
        pairs.append((db_path, name))

    print(f"Merging {len(pairs)} databases...")
    merge_databases(pairs, args.output)


if __name__ == "__main__":
    main()
