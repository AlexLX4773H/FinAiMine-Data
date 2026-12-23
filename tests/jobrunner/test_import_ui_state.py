from jobrunner.platform.state_store import StateStore
from scripts.import_ui_state import import_missing


def test_import_preserves_existing_settings_and_versions(tmp_path):
    old, new = tmp_path / "old.db", tmp_path / "new.db"
    legacy, current = StateStore(old), StateStore(new)
    legacy.put("alice", "prefs", "old", 0)
    current.put("alice", "prefs", "new", 0)
    legacy.put("bob", "watchlist", [], 0)
    legacy.put("bob", "watchlist", ["TCS"], 1)
    assert import_missing(old, new) == 1
    assert import_missing(old, new) == 0
    assert current.get("bob", "watchlist") == (["TCS"], 2)
    assert current.get("alice", "prefs") == ("new", 1)
    assert legacy.get("alice", "prefs") == ("old", 1)
