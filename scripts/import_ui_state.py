"""Import missing UI settings from a previous AI deployment on the same Docker host."""

import shutil
import sqlite3
from tempfile import TemporaryDirectory
from contextlib import closing
from pathlib import Path


def import_missing(source: Path, destination: Path) -> int:
    # Require both existing stores. Never create a database on a mistaken mount.
    # SQLite needs a writable directory for the WAL index. Copy the stopped
    # service's database and any pending WAL into a private temporary directory.
    with TemporaryDirectory() as tmp, closing(
        sqlite3.connect(destination.resolve().as_uri() + "?mode=rw", uri=True)
    ) as db:
        snapshot = Path(tmp) / source.name
        shutil.copyfile(source, snapshot)
        wal = source.with_name(source.name + "-wal")
        if wal.exists():
            shutil.copyfile(wal, Path(tmp) / wal.name)
        db.execute("ATTACH DATABASE ? AS legacy", (snapshot.resolve().as_uri() + "?mode=ro",))
        with db:
            cursor = db.execute("""
                INSERT INTO main.user_state (username, key, value_json, version, updated_at)
                SELECT username, key, value_json, version, updated_at FROM legacy.user_state
                WHERE true ON CONFLICT(username, key) DO NOTHING
            """)
            return cursor.rowcount


if __name__ == "__main__":
    count = import_missing(Path("/legacy/user_state.db"), Path("/data/state/user_state.db"))
    print(f"Imported {count} previously missing settings.")
