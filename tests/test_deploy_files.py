"""The CasaOS web-UI compose file must stay in step with the main compose file."""

import re
from pathlib import Path

import yaml

from config import resources as r

ROOT = Path(__file__).resolve().parents[1]
MAIN = yaml.safe_load((ROOT / "deploy/casaos/docker-compose.yml").read_text(encoding="utf-8"))
CASA = yaml.safe_load((ROOT / "deploy/casaos/casaos-app.yml").read_text(encoding="utf-8"))
ALWAYS_ON = ["spark-master", "spark-worker", "spark-history", "finaimine-jobs", "finaimine-workspace"]
VOLUMES = ["/DATA/FinAiMine/delta_warehouse:/data/delta_warehouse", "/DATA/AppData/finaimine:/data/state",
           "/DATA/FinAiMine/notebooks:/data/notebooks", "/DATA/FinAiMine/config:/data/config"]
SECRETS = ("JOBRUNNER_USERNAME", "JOBRUNNER_PASSWORD", "JOBRUNNER_SECRET_KEY", "JOBRUNNER_PORTFOLIO_KEY",
           "SEC_CONTACT_EMAIL")


def _same_command(main_cmd, casa_cmd):
    """Main-file ${VAR:-default} items match any literal value in the CasaOS file."""
    if len(main_cmd) != len(casa_cmd):
        return False
    return all(re.fullmatch(r"\$\{[^}]+\}", m) or m == c for m, c in zip(main_cmd, casa_cmd))


def test_casaos_app_runs_the_always_on_services_only():
    assert sorted(CASA["services"]) == sorted(ALWAYS_ON)


def test_data_group_rename_preserves_storage_names():
    assert MAIN["name"] == CASA["name"] == "finaimine-data"
    for volume in ("finaimine-warehouse", "finaimine-state"):
        assert MAIN["volumes"][volume]["name"] == f"finaimine_{volume}"


def test_every_service_uses_the_finaimine_data_image():
    for compose in (MAIN, CASA):
        for name, svc in compose["services"].items():
            assert svc.get("image", MAIN["x-finaimine"]["image"]) == "finaimine-data", name


def test_casaos_app_uses_the_local_image_and_never_builds_or_pulls():
    image = MAIN["services"]["spark-master"]["image"]
    for name, svc in CASA["services"].items():
        assert "build" not in svc, name
        assert (svc["image"], svc["pull_policy"]) == (image, "never"), name


def test_casaos_app_matches_the_main_compose_file():
    for name in ALWAYS_ON:
        main, casa = MAIN["services"][name], CASA["services"][name]
        for key in ("hostname", "ports", "healthcheck", "restart", "stop_grace_period"):
            assert casa.get(key) == main.get(key), f"{name}.{key}"
        assert _same_command(main["command"], casa["command"]), f"{name}.command"
        # The main file blanks the login secrets on every service (to override env_file); the CasaOS file
        # has no env_file, so it simply leaves them out of every service but finaimine-jobs.
        main_env = set(main["environment"]) - (set() if name == "finaimine-jobs" else set(SECRETS))
        assert main_env <= set(casa["environment"]), f"{name}.environment"
        assert casa["volumes"] == VOLUMES, f"{name}.volumes"


def test_network_has_a_fixed_name_in_both_files():
    for doc in (MAIN, CASA):
        assert doc["networks"]["finaimine"] == {"name": "finaimine-net"}
        assert all(s.get("networks") == ["finaimine"] for name, s in doc["services"].items())


def test_casaos_app_opens_the_job_app():
    meta = CASA["x-casaos"]
    assert (meta["main"], meta["port_map"], meta["scheme"]) == ("finaimine-jobs", "8090", "http")


def test_casaos_template_ships_no_password():
    env = CASA["services"]["finaimine-jobs"]["environment"]
    assert env["JOBRUNNER_PASSWORD"] == "" and env["JOBRUNNER_SECRET_KEY"] == ""
    assert env["JOBRUNNER_PORTFOLIO_KEY"] == ""
    # Only finaimine-jobs holds the login secrets; the workspace no longer has the password.
    assert "JOBRUNNER_PASSWORD" not in CASA["services"]["finaimine-workspace"]["environment"]


def test_compose_gives_the_login_secrets_to_finaimine_jobs_only():
    for name, svc in MAIN["services"].items():
        env = svc.get("environment", {})
        if name == "finaimine-jobs":
            assert env["JOBRUNNER_USERNAME"] == "${JOBRUNNER_USERNAME:-admin}"
            assert env["JOBRUNNER_PASSWORD"] == "${JOBRUNNER_PASSWORD:-}"
            assert env["JOBRUNNER_SECRET_KEY"] == "${JOBRUNNER_SECRET_KEY:-}"
            assert env["JOBRUNNER_PORTFOLIO_KEY"] == "${JOBRUNNER_PORTFOLIO_KEY:-}"
        else:
            # env_file: .env hands every service the secrets; a blank here overrides them.
            assert all(env.get(k) == "" for k in SECRETS), name


def test_casaos_lists_login_settings_on_finaimine_jobs_only():
    for name, svc in CASA["services"].items():
        env = svc["environment"]
        if name == "finaimine-jobs":
            assert env["JOBRUNNER_USERNAME"] == "admin"
            assert env["JOBRUNNER_PASSWORD"] == "" and env["JOBRUNNER_SECRET_KEY"] == ""
            assert env["JOBRUNNER_PORTFOLIO_KEY"] == ""
        else:
            assert not set(SECRETS) & set(env), name


def test_return_origins_on_finaimine_jobs_only():
    # Not a secret, but only the job app's login page reads it, so only finaimine-jobs declares it (env_file hands every variable to every service).
    for name, svc in MAIN["services"].items():
        assert ("JOBRUNNER_RETURN_ORIGINS" in svc.get("environment", {})) == (name == "finaimine-jobs"), name
    for name, svc in CASA["services"].items():
        assert ("JOBRUNNER_RETURN_ORIGINS" in svc["environment"]) == (name == "finaimine-jobs"), name
    assert MAIN["services"]["finaimine-jobs"]["environment"]["JOBRUNNER_RETURN_ORIGINS"] == "${JOBRUNNER_RETURN_ORIGINS:-}"
    assert CASA["services"]["finaimine-jobs"]["environment"]["JOBRUNNER_RETURN_ORIGINS"] == ""
    for template in (".env.example", ".env.windows.example"):
        assert _dotenv(ROOT / "deploy/casaos" / template)["JOBRUNNER_RETURN_ORIGINS"] == "", template


def test_proxy_headers_and_spike_ratio_on_finaimine_jobs_only():
    for compose in (MAIN, CASA):
        assert "--proxy-headers" in compose["services"]["finaimine-jobs"]["command"]
        for name, svc in compose["services"].items():
            env = svc.get("environment", {})
            assert ("FORWARDED_ALLOW_IPS" in env) == (name == "finaimine-jobs"), name
            assert ("DELIVERY_SPIKE_RATIO" in env) == (name == "finaimine-jobs"), name
    assert MAIN["services"]["finaimine-jobs"]["environment"]["FORWARDED_ALLOW_IPS"] == "${FORWARDED_ALLOW_IPS:-127.0.0.1}"
    assert CASA["services"]["finaimine-jobs"]["environment"]["FORWARDED_ALLOW_IPS"] == "127.0.0.1"
    assert MAIN["services"]["finaimine-jobs"]["environment"]["DELIVERY_SPIKE_RATIO"] == "${DELIVERY_SPIKE_RATIO:-1.5}"
    assert CASA["services"]["finaimine-jobs"]["environment"]["DELIVERY_SPIKE_RATIO"] == "1.5"
    for template in (".env.example", ".env.windows.example"):
        env = _dotenv(ROOT / "deploy/casaos" / template)
        assert env["FORWARDED_ALLOW_IPS"] == "127.0.0.1", template
        assert env["DELIVERY_SPIKE_RATIO"] == "1.5", template


def test_viewer_predictions_and_client_ip_header_on_finaimine_jobs_only():
    for compose in (MAIN, CASA):
        for name, svc in compose["services"].items():
            env = svc.get("environment", {})
            assert ("JOBRUNNER_VIEWER_PREDICTIONS" in env) == (name == "finaimine-jobs"), name
            assert ("JOBRUNNER_CLIENT_IP_HEADER" in env) == (name == "finaimine-jobs"), name
    assert MAIN["services"]["finaimine-jobs"]["environment"]["JOBRUNNER_VIEWER_PREDICTIONS"] == "${JOBRUNNER_VIEWER_PREDICTIONS:-false}"
    assert CASA["services"]["finaimine-jobs"]["environment"]["JOBRUNNER_VIEWER_PREDICTIONS"] == "false"
    assert MAIN["services"]["finaimine-jobs"]["environment"]["JOBRUNNER_CLIENT_IP_HEADER"] == "${JOBRUNNER_CLIENT_IP_HEADER:-}"
    assert CASA["services"]["finaimine-jobs"]["environment"]["JOBRUNNER_CLIENT_IP_HEADER"] == ""
    for template in (".env.example", ".env.windows.example"):
        env = _dotenv(ROOT / "deploy/casaos" / template)
        assert env["JOBRUNNER_VIEWER_PREDICTIONS"] == "false", template
        assert env["JOBRUNNER_CLIENT_IP_HEADER"] == "", template


def test_accounts_and_host_settings_on_finaimine_jobs_only():
    expected = {
        "JOBRUNNER_SIGNUP_ENABLED": "false",
        "JOBRUNNER_SIGNUP_DAILY_LIMIT": "20",
        "JOBRUNNER_DASHBOARD_HOSTS": "",
        "JOBRUNNER_DATA_HOSTS": "",
        "JOBRUNNER_INTERNAL_HOSTS": "",
        "JOBRUNNER_DATA_URL": "",
    }
    for compose in (MAIN, CASA):
        for name, svc in compose["services"].items():
            env = svc.get("environment", {})
            for key in expected:
                assert (key in env) == (name == "finaimine-jobs"), f"{name}.{key}"
    for key, default in expected.items():
        assert MAIN["services"]["finaimine-jobs"]["environment"][key] == f"${{{key}:-{default}}}", key
        assert CASA["services"]["finaimine-jobs"]["environment"][key] == default, key
    for template in (".env.example", ".env.windows.example"):
        env = _dotenv(ROOT / "deploy/casaos" / template)
        for key, default in expected.items():
            assert env[key] == default, f"{template}.{key}"


def test_jobs_container_starts_as_root_in_both_files():
    # PID 1 (tini) runs as root so the app user can't read its environment; the entrypoint drops to app.
    for compose in (MAIN, CASA):
        for name, svc in compose["services"].items():
            if name == "finaimine-jobs":
                assert svc["user"] == "0:0", name
            else:
                assert "user" not in svc, name


def test_env_templates_have_the_admin_username():
    for template in (".env.example", ".env.windows.example"):
        env = _dotenv(ROOT / "deploy/casaos" / template)
        assert env["JOBRUNNER_USERNAME"] == "admin", template
        assert env["JOBRUNNER_PASSWORD"] == "", template
        assert env["JOBRUNNER_PORTFOLIO_KEY"] == "", template


def test_sec_contact_email_on_finaimine_jobs_only():
    for name, svc in MAIN["services"].items():
        env = svc.get("environment", {})
        if name == "finaimine-jobs":
            assert env["SEC_CONTACT_EMAIL"] == "${SEC_CONTACT_EMAIL:-}"
        else:
            assert env.get("SEC_CONTACT_EMAIL") == "", name
    for name, svc in CASA["services"].items():
        env = svc["environment"]
        assert ("SEC_CONTACT_EMAIL" in env) == (name == "finaimine-jobs"), name
    assert CASA["services"]["finaimine-jobs"]["environment"]["SEC_CONTACT_EMAIL"] == ""
    assert _dotenv(ROOT / "deploy/casaos/.env.example")["SEC_CONTACT_EMAIL"] == ""
    assert _dotenv(ROOT / ".env.example")["SEC_CONTACT_EMAIL"] == ""


def test_entrypoint_drops_root_with_app_home():
    text = (ROOT / "docker/entrypoint.sh").read_text(encoding="utf-8")
    assert "setpriv --reuid=app --regid=app --init-groups" in text and "HOME=/home/app" in text
    # The drop comes before anything is created, so no state folder is root-owned.
    assert text.index("setpriv") < text.index("mkdir")


def test_spark_kill_links_are_off():
    assert "spark.ui.killEnabled false" in (ROOT / "docker/spark-defaults.conf").read_text(encoding="utf-8")
    assert "$SPARK_HOME/conf/spark-defaults.conf" in DOCKERFILE


def test_workspace_runs_jupyter_with_interactive_spark():
    for compose in (MAIN, CASA):
        ws = compose["services"]["finaimine-workspace"]
        assert ws["ports"] == ["8888:8888"]
        assert ws["command"] == ["jupyter", "lab", "--config=/app/docker/jupyter_server_config.py"]
        assert ws["environment"]["FINAIMINE_SPARK_ROLE"] == "interactive"
        assert {"INTERACTIVE_SPARK_CORES", "INTERACTIVE_SPARK_MEMORY"} <= set(ws["environment"])
        # The SQL editor's kernel runs inside the job app (Task 8) and needs the same sizes.
        jobs = compose["services"]["finaimine-jobs"]["environment"]
        assert {"INTERACTIVE_SPARK_CORES", "INTERACTIVE_SPARK_MEMORY"} <= set(jobs)


def test_notebooks_folder_is_mounted_everywhere():
    notebooks = "${FINAIMINE_NOTEBOOKS_DIR:-../../notebooks}:/data/notebooks"
    for name in ("finaimine-jobs", "finaimine-workspace"):
        assert notebooks in MAIN["services"][name]["volumes"], name
        assert "/DATA/FinAiMine/notebooks:/data/notebooks" in CASA["services"][name]["volumes"], name


def test_config_folder_is_mounted_everywhere():
    for name in ALWAYS_ON:
        assert "${FINAIMINE_CONFIG_DIR:-../../../FinAiMine-shared/config}:/data/config" in MAIN["services"][name]["volumes"], name


def test_main_compose_uses_only_host_storage_for_config():
    assert "finaimine-config" not in MAIN["volumes"]


def test_image_points_the_store_at_the_config_folder():
    dockerfile = (ROOT / "docker/Dockerfile").read_text(encoding="utf-8")
    assert "CONFIG_STORE_PATH=/data/config" in dockerfile
    assert "/data/config" in next(line for line in dockerfile.splitlines() if "chown -R app:app /data" in line)


def test_job_app_knows_the_host_config_folder():
    assert "FINAIMINE_CONFIG_DIR" in MAIN["services"]["finaimine-jobs"]["environment"]
    assert CASA["services"]["finaimine-jobs"]["environment"]["FINAIMINE_CONFIG_DIR"] == "/DATA/FinAiMine/config"


def test_old_google_news_switch_is_gone_from_the_deploy_files():
    for path in ("deploy/casaos/casaos-app.yml", "deploy/casaos/.env.example", "deploy/casaos/.env.windows.example"):
        assert "GOOGLE_NEWS_RSS_ENABLED" not in (ROOT / path).read_text(encoding="utf-8"), path


def test_env_templates_name_the_config_folder():
    assert "FINAIMINE_CONFIG_DIR=/DATA/FinAiMine/config" in (ROOT / "deploy/casaos/.env.example").read_text(encoding="utf-8")
    windows = (ROOT / "deploy/casaos/.env.windows.example").read_text(encoding="utf-8")
    assert "FINAIMINE_CONFIG_DIR=C:/FinAiMine/config" in windows


def test_job_app_gets_time_to_stop_cleanly():
    # Docker's default 10 s would kill the app before it finishes stopping a running job (20 s grace).
    for compose in (MAIN, CASA):
        assert compose["services"]["finaimine-jobs"]["stop_grace_period"] == "30s"


# --------------------------------------------------------------------------- resource sizing

SIZING_INPUTS = ["FINAIMINE_PROFILE", "FINAIMINE_CPUS", "FINAIMINE_MEMORY"]
DOCKERFILE = (ROOT / "docker/Dockerfile").read_text(encoding="utf-8")


def _dotenv(path):
    """KEY=value lines of an env template (comments and blank lines skipped)."""
    out = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            out[key.strip()] = value.split(" #")[0].strip()
    return out


def test_worker_reads_its_size_from_the_environment():
    # Spark's Worker reads SPARK_WORKER_CORES / SPARK_WORKER_MEMORY itself, after the entrypoint sizes them.
    for compose in (MAIN, CASA):
        worker = compose["services"]["spark-worker"]
        assert "--cores" not in worker["command"] and "--memory" not in worker["command"]
        assert {"SPARK_WORKER_CORES", "SPARK_WORKER_MEMORY"} <= set(worker["environment"])


def test_every_service_gets_the_sizing_inputs():
    for compose in (MAIN, CASA):
        for name, svc in compose["services"].items():
            assert set(SIZING_INPUTS) <= set(svc["environment"]), name


def test_main_compose_leaves_unset_sizes_to_the_entrypoint():
    for name, svc in MAIN["services"].items():
        for var, value in svc["environment"].items():
            if var in r.SIZING_VARS or var in SIZING_INPUTS:
                assert value == f"${{{var}:-}}", f"{name}.{var}"


def test_main_compose_keeps_data_in_docker_volumes_unless_a_folder_is_given():
    volumes = ["${FINAIMINE_WAREHOUSE_DIR:-finaimine-warehouse}:/data/delta_warehouse",
               "${FINAIMINE_STATE_DIR:-finaimine-state}:/data/state",
               "${FINAIMINE_NOTEBOOKS_DIR:-../../notebooks}:/data/notebooks",
               "${FINAIMINE_CONFIG_DIR:-../../../FinAiMine-shared/config}:/data/config"]
    for name, svc in MAIN["services"].items():
        assert svc["volumes"] == volumes, name
    assert {"finaimine-warehouse", "finaimine-state"} <= set(MAIN["volumes"])


def test_casaos_app_keeps_the_server_sizes():
    svc = CASA["services"]
    for name in ALWAYS_ON:
        assert svc[name]["environment"]["FINAIMINE_PROFILE"] == "server-12g", name
    for name in ("spark-master", "spark-worker", "spark-history"):
        assert svc[name]["environment"]["SPARK_DAEMON_MEMORY"] == "512m", name
    worker, jobs = svc["spark-worker"]["environment"], svc["finaimine-jobs"]["environment"]
    assert (worker["SPARK_WORKER_CORES"], worker["SPARK_WORKER_MEMORY"]) == ("3", "4g")
    assert (jobs["SPARK_DRIVER_MEMORY"], jobs["SPARK_EXECUTOR_MEMORY"], jobs["SPARK_SHUFFLE_PARTITIONS"]) == \
        ("1536m", "3g", "6")
    for name in ("finaimine-jobs", "finaimine-workspace"):
        env = svc[name]["environment"]
        assert (env["INTERACTIVE_SPARK_CORES"], env["INTERACTIVE_SPARK_MEMORY"]) == ("1", "1g"), name


def test_image_takes_sizing_and_user_ids_as_build_args():
    args = re.findall(r"^ARG (\w+)", DOCKERFILE, re.MULTILINE)
    assert {"APP_UID", "APP_GID", *SIZING_INPUTS, *r.SIZING_VARS} <= set(args)
    # Sizing args come after the app is copied in, so changing one doesn't re-run pip.
    copy_app = DOCKERFILE.index("COPY --chown=app:app . /app")
    for var in [*SIZING_INPUTS, *r.SIZING_VARS]:
        assert DOCKERFILE.index(f"ARG {var}") > copy_app, var
    assert "config.resources --check" in DOCKERFILE
    assert {"APP_UID", "APP_GID", "FINAIMINE_PROFILE"} <= set(MAIN["services"]["spark-master"]["build"]["args"])


def test_entrypoint_sizes_spark_before_running_the_command():
    entrypoint = (ROOT / "docker/entrypoint.sh").read_text(encoding="utf-8")
    assert entrypoint.index("python -m config.resources --shell") < entrypoint.index('exec "$@"')


def test_linux_env_template_is_the_server():
    env = _dotenv(ROOT / "deploy/casaos/.env.example")
    assert env["FINAIMINE_PROFILE"] == "server-12g"
    assert env["FINAIMINE_WAREHOUSE_DIR"] == "/DATA/FinAiMine/delta_warehouse"
    assert env["FINAIMINE_STATE_DIR"] == "/DATA/AppData/finaimine"
    assert env["FINAIMINE_NOTEBOOKS_DIR"] == "/DATA/FinAiMine/notebooks"
    assert {"INTERACTIVE_SPARK_CORES", "INTERACTIVE_SPARK_MEMORY"} <= set(env)
    r.validate(env, {})


def test_windows_env_template_is_the_laptop():
    env = _dotenv(ROOT / "deploy/casaos/.env.windows.example")
    assert env["FINAIMINE_PROFILE"] == "laptop-32g"
    assert env["FINAIMINE_WAREHOUSE_DIR"] == "C:/FinAiMine/delta_warehouse"
    assert env["FINAIMINE_STATE_DIR"] == ""  # SQLite and the writer lock stay in a Docker volume
    assert env["FINAIMINE_NOTEBOOKS_DIR"] == "C:/FinAiMine/notebooks"
    assert {"INTERACTIVE_SPARK_CORES", "INTERACTIVE_SPARK_MEMORY"} <= set(env)
    assert env["SERVER_HOST"] == "localhost"
    assert env["JOBRUNNER_SECRET_KEY"] == ""
    r.validate(env, {})


def test_image_runs_notebooks_with_the_app_on_the_path():
    assert "PYTHONPATH=/app" in DOCKERFILE
    assert "/home/app/.ipython/profile_default/startup/00-finaimine.py" in DOCKERFILE
    entrypoint = (ROOT / "docker/entrypoint.sh").read_text(encoding="utf-8")
    assert "/data/state/notebook_runs" in entrypoint


def test_readme_runs_commands_in_the_jobs_container_as_app():
    # finaimine-jobs is configured as root, and `docker exec` uses that user: without -u app, a pipeline
    # run would leave root-owned files in /data/state and the warehouse that the app can't write to.
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    execs = re.findall(r"docker (?:compose )?exec\b[^`\n]*", readme)
    assert any("finaimine-jobs" in e for e in execs)
    for command in execs:
        assert "-u app" in command, command


def test_image_leaves_out_the_local_config_store():
    # The dev store (./config_store) holds this PC's lists and run state; containers use /data/config.
    ignored = (ROOT / ".dockerignore").read_text(encoding="utf-8").split()
    assert "config_store" in ignored
