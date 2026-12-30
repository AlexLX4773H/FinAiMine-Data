"""The --market argument: a job started for one country must never run for the other."""

import argparse
import sys
from typing import List, Optional, Sequence

from config import settings
from config.markets import get_market


def require_market(argv: Optional[Sequence[str]] = None) -> List[str]:
    """The arguments (sys.argv's by default) without --market, after checking it against this process's MARKET.

    Exits with code 2 when they name another country, so call it before anything is read or written. Without
    --market nothing is checked: jobs started by hand follow MARKET, and an empty MARKET means India.
    """
    parser = argparse.ArgumentParser(add_help=False, allow_abbrev=False, usage="[--market IN|US] ...")
    parser.add_argument("--market", action="append", default=[])
    args, rest = parser.parse_known_args(sys.argv[1:] if argv is None else list(argv))
    for value in args.market:
        try:
            wanted = get_market(value)
        except ValueError as e:
            parser.error(str(e))
        if wanted.id != settings.MARKET:
            parser.error(f"--market {wanted.id} was asked for, but this process works for {settings.MARKET} "
                         f"(the MARKET environment variable). Nothing was read or written.")
    return rest
