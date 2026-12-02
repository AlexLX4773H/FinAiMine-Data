"""The CasaOS web-UI compose file must stay in step with the main compose file."""

import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
MAIN = yaml.safe_load((ROOT / "deploy/casaos/docker-compose.yml").read_text(encoding="utf-8"))
CASA = yaml.safe_load((ROOT / "deploy/casaos/casaos-app.yml").read_text(encoding="utf-8"))
ALWAYS_ON = ["spark-master", "spark-worker", "spark-history", "finaimine-jobs"]
VOLUMES = ["/DATA/FinAiMine/delta_warehouse:/data/delta_warehouse", "/DATA/AppData/finaimine:/data/state"]


def _same_command(main_cmd, casa_cmd):
    """Main-file ${VAR:-default} items match any literal value in the CasaOS file."""
    if len(main_cmd) != len(casa_cmd):
        return False
    return all(re.fullmatch(r"\$\{[^}]+\}", m) or m == c for m, c in zip(main_cmd, casa_cmd))


def test_casaos_app_runs_the_always_on_services_only():
    assert sorted(CASA["services"]) == sorted(ALWAYS_ON)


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
        assert set(main["environment"]) <= set(casa["environment"]), f"{name}.environment"
        assert casa["volumes"] == VOLUMES, f"{name}.volumes"


def test_casaos_app_opens_the_job_app():
    meta = CASA["x-casaos"]
    assert (meta["main"], meta["port_map"], meta["scheme"]) == ("finaimine-jobs", "8090", "http")


def test_casaos_template_ships_no_password():
    env = CASA["services"]["finaimine-jobs"]["environment"]
    assert env["JOBRUNNER_PASSWORD"] == "" and env["JOBRUNNER_SECRET_KEY"] == ""


def test_job_app_gets_time_to_stop_cleanly():
    # Docker's default 10 s would kill the app before it finishes stopping a running job (20 s grace).
    for compose in (MAIN, CASA):
        assert compose["services"]["finaimine-jobs"]["stop_grace_period"] == "30s"
