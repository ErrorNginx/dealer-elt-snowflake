"""CLI: python -m generator.cli --date 2026-12-01 [--files-only]

Writes the dealer/HQ files for one business day. The workshop simulation needs a
database connection and runs from the Airflow DAG `generate_daily`.
"""

from __future__ import annotations

import argparse
import json
from datetime import date

from generator.dealer_files import generate_files


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    args = parser.parse_args()
    print(json.dumps(generate_files(args.date), indent=2))


if __name__ == "__main__":
    main()
