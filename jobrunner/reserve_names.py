"""Reserve historical usernames against public self-registration.

    python -m jobrunner.reserve_names name1 name2
"""

import argparse
import os
import sys
from pathlib import Path
from typing import Optional, Sequence

from jobrunner.config import normalize_username
from jobrunner.db import Db


def reserve_names(db_path: Path, raw_names: Sequence[str], *, reason: str = "manual") -> int:
    normalized = []
    seen = set()
    for raw in raw_names:
        name = normalize_username(raw)
        if name not in seen:
            seen.add(name)
            normalized.append(name)
    if not normalized:
        return 0
    db = Db(db_path)
    db.init()
    return db.reserve_usernames(normalized, reason=reason)


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Reserve usernames against public sign-up.")
    parser.add_argument(
        "--db",
        type=Path,
        default=None,
        help="Path to jobrunner.db (defaults to JOBRUNNER_STATE_DIR/jobrunner.db).",
    )
    parser.add_argument("names", nargs="+", help="Usernames to reserve (3-32 chars).")
    args = parser.parse_args(argv)
    db_path = args.db
    if db_path is None:
        db_path = Path(os.environ.get("JOBRUNNER_STATE_DIR") or "/data/state") / "jobrunner.db"
    if not db_path.exists():
        print(f"Database not found: {db_path}", file=sys.stderr)
        return 1
    try:
        added = reserve_names(db_path, args.names)
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    print(f"Reserved {added} new username(s) ({len(args.names)} supplied).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
