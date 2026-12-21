"""
Synthetic source for SCD practice.

Writes what the airport master system shows in a given month.
The file is overwritten each time: like a real source, it only shows the current state.
"""

import argparse
import csv
from pathlib import Path

OUT = Path("data/synthetic/airport_names.csv")

# month -> rows the source system shows in that month: (airport_code, city_name, updated_at)
SOURCE_BY_MONTH = {
    "2026-01": [
        ("BOS", "Boston, MA", "2025-01-01"),
        ("ORD", "Chicgo, IL", "2025-01-01"),
        ("SEA", "Seattle, WA", "2025-01-01"),
    ],
    "2026-02": [
        ("BOS", "Boston, MA", "2025-01-01"),
        ("ORD", "Chicago, IL", "2026-02-10"),
        ("SEA", "Seattle, WA", "2025-01-01"),
    ],
    "2026-03": [
        ("BOS", "Boston, MA", "2025-01-01"),
        ("ORD", "Chicago, IL", "2026-02-10"),
        ("SEA", "Seattle/Tacoma, WA", "2026-03-01"),
    ],
}

def main():
    parser = argparse.ArgumentParser() # Turns command-line text into Python variables.
    # In terminal: python3 scripts/generate_airport_names.py --month 2026-01
    # In python: args.month -> "2026-01"
    parser.add_argument("--month", required=True, choices=sorted(SOURCE_BY_MONTH))
    args = parser.parse_args()

    OUT.parent.mkdir(parents=True, exist_ok=True)

    with OUT.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["airport_code", "city_name", "updated_at"])
        writer.writerows(SOURCE_BY_MONTH[args.month])
    print(f"wrote {OUT} for {args.month}")


if __name__ == "__main__":
    main()
