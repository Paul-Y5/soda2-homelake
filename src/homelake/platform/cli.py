"""`homelake` command line. Each subcommand maps to one mechanism, so the demo
can be driven step by step from a terminal during the presentation.

    homelake init                 create catalog tables
    homelake sources              list declared sources (homelake.toml)
    homelake ingest [SOURCE]      run one ingestion pass
    homelake monitor              poll sources forever
    homelake compact [--loop]     run the compaction middleware
    homelake gc                   delete unreferenced tombstoned files
    homelake sql "SELECT ..."     unified SQL (add --as-of ds=42 for time travel)
    homelake shell                interactive SQL REPL
    homelake history DATASET      schema versions + snapshots
    homelake studio               launch the web UI
"""

from __future__ import annotations

import argparse
import sys

from homelake.platform.sources import load_sources


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="homelake")
    p.add_argument("--config", default="homelake.toml")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("init")
    sub.add_parser("sources")
    sub.add_parser("ingest").add_argument("source", nargs="?")
    sub.add_parser("monitor")
    sub.add_parser("compact").add_argument("--loop", action="store_true")
    sub.add_parser("gc")
    q = sub.add_parser("sql")
    q.add_argument("query")
    q.add_argument("--as-of", action="append", default=[], metavar="DATASET=SNAPSHOT")
    sub.add_parser("shell")
    sub.add_parser("history").add_argument("dataset")
    sub.add_parser("studio")

    args = p.parse_args(argv)

    if args.cmd == "sources":
        for s in load_sources(args.config):
            print(f"{s.name:20} {s.kind:10} {s.mode:9} {s.uri}")
        return 0

    if args.cmd == "studio":
        import subprocess
        from pathlib import Path

        app = Path(__file__).with_name("studio.py")
        return subprocess.call([sys.executable, "-m", "streamlit", "run", str(app)])

    # TODO: wire the remaining commands to Catalog / ingestion / QueryService / Compactor.
    print(f"'{args.cmd}' is not implemented yet", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
