"""Break a COPY of a CSV source for the demo: blank out part of one column.

Usage:  python3 tools/demo_drift.py FILE.csv COLUMN [--share 0.6]
"""

from __future__ import annotations

import argparse
import csv
import random
import sys
from pathlib import Path


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("file", type=Path)
    parser.add_argument("column")
    parser.add_argument("--share", type=float, default=0.6)
    args = parser.parse_args()

    path = args.file.resolve()
    if path.is_relative_to(Path(__file__).resolve().parents[1]):
        parser.error("this file is in the repository. Copy the data first and use the copy.")
    with path.open(newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        fields, rows = list(reader.fieldnames or []), list(reader)
    if args.column not in fields:
        parser.error(f"no column {args.column}. Columns: {', '.join(fields)}")
    hit = random.Random(1).sample(rows, round(len(rows) * args.share))
    for row in hit:
        row[args.column] = ""
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fields)
        writer.writeheader()
        writer.writerows(rows)
    print(f"Blanked {args.column} in {len(hit)} of {len(rows)} rows of {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
