#!/usr/bin/env python3
"""Inspect Parquet files in the StreamGuard data lake."""

import argparse
from pathlib import Path

import pyarrow.parquet as pq


def inspect_lake(base_path: str, layer: str = "raw", limit: int = 5):
    path = Path(base_path) / layer
    if not path.exists():
        print(f"No data at {path}")
        return

    files = list(path.rglob("*.parquet"))
    print(f"Layer: {layer}")
    print(f"Files found: {len(files)}")
    if not files:
        return

    total_rows = 0
    for f in files[:limit]:
        table = pq.read_table(f)
        rows = table.num_rows
        total_rows += rows
        print(f"  {f.relative_to(path)}: {rows} rows, columns={table.column_names}")

    if len(files) > limit:
        for f in files[limit:]:
            total_rows += pq.read_table(f).num_rows
    print(f"Total rows (all files): {total_rows}")


def main():
    parser = argparse.ArgumentParser(description="Inspect StreamGuard data lake")
    parser.add_argument("--path", default="data", help="Data lake base path")
    parser.add_argument("--layer", default="raw", choices=["raw", "processed", "curated"])
    parser.add_argument("--limit", type=int, default=5, help="Max files to detail")
    args = parser.parse_args()
    inspect_lake(args.path, args.layer, args.limit)


if __name__ == "__main__":
    main()
