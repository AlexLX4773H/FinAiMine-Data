"""Job runner settings from environment variables (validated; secrets are never echoed)."""

import math
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Mapping
from urllib.parse import urlparse

from jobrunner.host_policy import parse_data_url, parse_host_list, validate_host_settings
from jobrunner.returnto import parse_origins


@dataclass(frozen=True)
class Settings:
    password: str
    secret_key: str
    state_dir: Path
    repo_dir: Path
    log_retention_days: int
    lock_wait_s: int
    spark_master_ui_url: str
    server_host: str
    tz: str = "Asia/Kolkata"
    notebooks_dir: Path = Path("/data/notebooks")
    sql_idle_min: int = 20
    sql_timeout_s: int = 300
    sql_max_rows: int = 1000
    username: str = "admin"
    host_warehouse_dir: str = ""
    host_notebooks_dir: str = ""
    host_config_dir: str = ""  # FINAIMINE_CONFIG_DIR: where /data/config lives on the host (shown on the Config page)
    warehouse_files_url: str = ""
    notebooks_files_url: str = ""
    return_origins: tuple[str, ...] = ()  # JOBRUNNER_RETURN_ORIGINS: platform UI origins /login may return to
    assistant_api_url: str = "http://localhost:8000"
    delivery_spike_ratio: float = 1.5  # DELIVERY_SPIKE_RATIO: platform API delivery spike threshold
    viewer_predictions: bool = False  # JOBRUNNER_VIEWER_PREDICTIONS: show model predictions to viewers
    client_ip_header: str = ""  # JOBRUNNER_CLIENT_IP_HEADER: proxy-overwritten header for login rate limiting
    signup_enabled: bool = False  # JOBRUNNER_SIGNUP_ENABLED: public viewer self-registration
    signup_daily_limit: int = 20  # JOBRUNNER_SIGNUP_DAILY_LIMIT: max successful signups per UTC date (1..1000)
    dashboard_hosts: tuple[str, ...] = ()  # JOBRUNNER_DASHBOARD_HOSTS: public dashboard hostnames
    data_hosts: tuple[str, ...] = ()  # JOBRUNNER_DATA_HOSTS: public workspace hostnames
    internal_hosts: tuple[str, ...] = ()  # JOBRUNNER_INTERNAL_HOSTS: extra internal hostnames
    data_url: str = ""  # JOBRUNNER_DATA_URL: canonical https://<data-host> (no trailing slash)
    portfolio_key: str = ""  # JOBRUNNER_PORTFOLIO_KEY: optional AES key for sealing portfolios (defaults to secret_key)

    @property
    def effective_portfolio_key(self) -> str:
        return self.portfolio_key or self.secret_key

    @property
    def portfolio_key_env(self) -> str:
        return "JOBRUNNER_PORTFOLIO_KEY" if self.portfolio_key else "JOBRUNNER_SECRET_KEY"

    @property
    def strict_hosts(self) -> bool:
        return bool(self.dashboard_hosts or self.data_hosts)

    @property
    def db_path(self) -> Path:
        return self.state_dir / "jobrunner.db"

    @property
    def user_state_db_path(self) -> Path:
        return self.state_dir / "user_state.db"

    @property
    def accounts_delta_path(self) -> Path:
        return self.state_dir / "accounts_delta"

    @property
    def logs_dir(self) -> Path:
        return self.state_dir / "logs"

    @property
    def lock_path(self) -> Path:
        return self.state_dir / "locks" / "writer.lock"

    @property
    def link_master(self) -> str:
        return f"http://{self.server_host}:9080"

    @property
    def link_history(self) -> str:
        return f"http://{self.server_host}:9180"

    @property
    def link_live(self) -> str:
        return f"http://{self.server_host}:9040"

    @property
    def jupyter_url(self) -> str:
        return f"http://{self.server_host}:8888"

    @property
    def notebook_runs_dir(self) -> Path:
        return self.state_dir / "notebook_runs"


_USERNAME_RE = re.compile(r"[a-z0-9._-]{3,32}")


def normalize_username(name: str) -> str:
    """Trim and lowercase a username; raise ValueError if it is not 3-32 of a-z, 0-9, dot, underscore, hyphen."""
    cleaned = name.strip().lower()
    if not _USERNAME_RE.fullmatch(cleaned):
        raise ValueError("Usernames are 3–32 characters: a–z, 0–9, dot, underscore, hyphen.")
    return cleaned


def _positive_int(env: Mapping[str, str], name: str, default: int) -> int:
    raw = (env.get(name) or "").strip() or str(default)
    try:
        value = int(raw)
    except ValueError:
        raise ValueError(f"{name} must be a whole number") from None
    if value < 1:
        raise ValueError(f"{name} must be at least 1")
    return value


def _positive_float(env: Mapping[str, str], name: str, default: float) -> float:
    raw = (env.get(name) or "").strip() or str(default)
    try:
        value = float(raw)
    except ValueError:
        raise ValueError(f"{name} must be a number above 0") from None
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a number above 0")
    return value


_HEADER_NAME_RE = re.compile(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+")


def _env_bool(env: Mapping[str, str], name: str, default: bool = False) -> bool:
    """True for 1 / true / yes (any case); false for 0 / false / no; default when unset or empty."""
    raw = (env.get(name) or "").strip().lower()
    if not raw:
        return default
    if raw in ("1", "true", "yes"):
        return True
    if raw in ("0", "false", "no"):
        return False
    raise ValueError(f"{name} must be true/false, yes/no or 1/0")


def _strict_bool(env: Mapping[str, str], name: str, default: bool = False) -> bool:
    raw = (env.get(name) or "").strip().lower()
    if not raw:
        return default
    if raw == "true":
        return True
    if raw == "false":
        return False
    raise ValueError(f"{name} must be true or false")


def _bounded_int(env: Mapping[str, str], name: str, default: int, minimum: int, maximum: int) -> int:
    raw = (env.get(name) or "").strip()
    if not raw:
        return default
    if not raw.isascii() or not raw.isdigit():
        raise ValueError(f"{name} must be a decimal integer between {minimum} and {maximum}")
    value = int(raw)
    if not minimum <= value <= maximum:
        raise ValueError(f"{name} must be a decimal integer between {minimum} and {maximum}")
    return value


def _header_name(env: Mapping[str, str], name: str) -> str:
    value = (env.get(name) or "").strip()
    if value and not _HEADER_NAME_RE.fullmatch(value):
        raise ValueError(f"{name} must be a valid HTTP header name")
    return value


def _http_url(raw: str, name: str) -> str:
    value = raw.strip()
    if not value:
        return ""
    parsed = urlparse(value)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError(f"{name} must start with http:// or https://")
    return value


def load_settings(env: Mapping[str, str] = os.environ) -> Settings:
    """Read the job runner settings. Errors name the variable, never a secret's value."""
    password = env.get("JOBRUNNER_PASSWORD") or ""
    if len(password) < 12:
        raise ValueError("JOBRUNNER_PASSWORD must be set and at least 12 characters")
    secret_key = env.get("JOBRUNNER_SECRET_KEY") or ""
    if len(secret_key) < 32:
        raise ValueError("JOBRUNNER_SECRET_KEY must be set and at least 32 characters")
    portfolio_key = env.get("JOBRUNNER_PORTFOLIO_KEY") or ""
    if portfolio_key and len(portfolio_key) < 32:
        raise ValueError("JOBRUNNER_PORTFOLIO_KEY must be at least 32 characters when set")
    try:
        username = normalize_username((env.get("JOBRUNNER_USERNAME") or "").strip() or "admin")
    except ValueError:
        raise ValueError(
            "JOBRUNNER_USERNAME must be 3–32 characters: a–z, 0–9, dot, underscore, hyphen") from None
    return_origins = parse_origins(env.get("JOBRUNNER_RETURN_ORIGINS") or "")
    dashboard_hosts = parse_host_list(env.get("JOBRUNNER_DASHBOARD_HOSTS") or "", "JOBRUNNER_DASHBOARD_HOSTS")
    data_hosts = parse_host_list(env.get("JOBRUNNER_DATA_HOSTS") or "", "JOBRUNNER_DATA_HOSTS")
    internal_hosts = parse_host_list(env.get("JOBRUNNER_INTERNAL_HOSTS") or "", "JOBRUNNER_INTERNAL_HOSTS")
    data_url = parse_data_url(env.get("JOBRUNNER_DATA_URL") or "", data_hosts)
    validate_host_settings(dashboard_hosts, data_hosts, internal_hosts, return_origins)
    return Settings(
        password=password,
        secret_key=secret_key,
        state_dir=Path(env.get("JOBRUNNER_STATE_DIR") or "/data/state"),
        repo_dir=Path(env.get("JOBRUNNER_REPO_DIR") or "/app"),
        log_retention_days=_positive_int(env, "JOBRUNNER_LOG_RETENTION_DAYS", 90),
        lock_wait_s=_positive_int(env, "JOBRUNNER_LOCK_WAIT_S", 600),
        spark_master_ui_url=env.get("SPARK_MASTER_UI_URL") or "http://spark-master:9080",
        server_host=env.get("SERVER_HOST") or "localhost",
        notebooks_dir=Path(env.get("JOBRUNNER_NOTEBOOKS_DIR") or "/data/notebooks"),
        sql_idle_min=_positive_int(env, "JOBRUNNER_SQL_IDLE_MIN", 20),
        sql_timeout_s=_positive_int(env, "JOBRUNNER_SQL_TIMEOUT_S", 300),
        sql_max_rows=_positive_int(env, "JOBRUNNER_SQL_MAX_ROWS", 1000),
        username=username,
        host_warehouse_dir=(env.get("FINAIMINE_WAREHOUSE_DIR") or "").strip(),
        host_notebooks_dir=(env.get("FINAIMINE_NOTEBOOKS_DIR") or "").strip(),
        host_config_dir=(env.get("FINAIMINE_CONFIG_DIR") or "").strip(),
        warehouse_files_url=_http_url(env.get("JOBRUNNER_WAREHOUSE_FILES_URL") or "", "JOBRUNNER_WAREHOUSE_FILES_URL"),
        notebooks_files_url=_http_url(env.get("JOBRUNNER_NOTEBOOKS_FILES_URL") or "", "JOBRUNNER_NOTEBOOKS_FILES_URL"),
        return_origins=return_origins,
        assistant_api_url=_http_url(env.get("ASSISTANT_API_URL", "http://localhost:8000"), "ASSISTANT_API_URL").rstrip("/"),
        delivery_spike_ratio=_positive_float(env, "DELIVERY_SPIKE_RATIO", 1.5),
        viewer_predictions=_env_bool(env, "JOBRUNNER_VIEWER_PREDICTIONS", False),
        client_ip_header=_header_name(env, "JOBRUNNER_CLIENT_IP_HEADER"),
        signup_enabled=_strict_bool(env, "JOBRUNNER_SIGNUP_ENABLED", False),
        signup_daily_limit=_bounded_int(env, "JOBRUNNER_SIGNUP_DAILY_LIMIT", 20, 1, 1000),
        dashboard_hosts=dashboard_hosts,
        data_hosts=data_hosts,
        internal_hosts=internal_hosts,
        data_url=data_url,
        portfolio_key=portfolio_key,
    )
