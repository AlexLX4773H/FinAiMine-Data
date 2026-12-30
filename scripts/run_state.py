"""
Reset or rebuild the run state (config_store/state/<source>.json) of the sources that load by date.

    python -m scripts.run_state reset --source prices --keys TCS.NS,INFY.NS
    python -m scripts.run_state rebuild [--source prices]

reset   forgets the listed keys' loaded dates, so the next run fetches them from the configured start.
rebuild reads the first and last date of every key from the source's Bronze table (every source if none is given).

The job app runs these as the reset_state and rebuild_state jobs, under the writer lock.
"""

import argparse
import logging
import sys
from typing import List, Optional, Sequence

from config import store
from config.market_args import require_market
from etl import run_state


def reset(source: str, keys: Sequence[str]) -> List[str]:
    """Remove the keys from the source's state; returns the ones that were there."""
    # A source with no state file yet is built from its table first: writing a near-empty file would make
    # every other key refetch the full backfill.
    state = run_state.load_or_bootstrap(source)
    removed = [key for key in keys if state.keys.pop(key, None) is not None]
    store.save_state(source, state)
    missing = [key for key in keys if key not in removed]
    print(f"{source}: reset {len(removed)} key(s): {', '.join(removed) or '-'}")
    if missing:
        print(f"{source}: not in the run state, nothing to reset: {', '.join(missing)}")
    return removed


def rebuild(sources: Sequence[str]) -> None:
    for source in sources:
        state = run_state.bootstrap(source, write=True)
        print(f"{source}: rebuilt from its Bronze table ({len(state.keys)} key(s))")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m scripts.run_state", description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    p_reset = sub.add_parser("reset", help="forget some keys' loaded dates")
    p_reset.add_argument("--source", required=True, choices=store.windowed_sources())
    p_reset.add_argument("--keys", required=True, help="comma-separated tickers, scheme codes or NSE")
    p_rebuild = sub.add_parser("rebuild", help="rebuild the state from the Bronze tables")
    p_rebuild.add_argument("--source", choices=store.windowed_sources())
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = _parser().parse_args(require_market(argv))
    if args.command == "reset":
        keys = [key.strip() for key in args.keys.split(",") if key.strip()]
        reset(args.source, keys)
    else:
        rebuild([args.source] if args.source else list(store.windowed_sources()))
    return 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    sys.exit(main())
