"""Synthetic data for the experiments. Not committed (data/ is git-ignored).

    python experiments/datagen.py --files 10000 --rows 100 --out data/raw/events

EXPLORE: use a real open dataset for credibility (e.g. NYC taxi trips split into
small files, or a Smart Home sensor dataset — links to the project's future vision).
"""

from __future__ import annotations

import argparse


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--files", type=int, default=1000)
    p.add_argument("--rows", type=int, default=100)
    p.add_argument("--format", choices=["csv", "json", "parquet"], default="json")
    p.add_argument(
        "--drift",
        choices=["none", "add", "widen", "rename", "drop", "break"],
        default="none",
        help="schema change to inject halfway through",
    )
    p.add_argument("--out", default="data/raw/events")
    p.parse_args()
    raise NotImplementedError  # TODO: duckdb COPY (SELECT ... FROM range(n)) TO ... per file


if __name__ == "__main__":
    main()
