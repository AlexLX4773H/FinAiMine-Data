"""Spark sizing per machine: explicit settings > image build defaults > profile (auto = measure)."""

import shlex
from pathlib import Path

import pytest

from config import resources as r

SIZING = r.SIZING_VARS
SERVER = r.Host(cpus=4, memory_mib=11878, kind="linux")            # i5-4590T, 12 GB, Ubuntu
LAPTOP_DD = r.Host(cpus=16, memory_mib=19968, kind="docker-desktop")  # i9-9980HK, Docker Desktop at 20 GB
LAPTOP_LINUX = r.Host(cpus=16, memory_mib=31950, kind="linux")      # the same laptop on native Linux
LAPTOP_DD_TODAY = r.Host(cpus=16, memory_mib=1961, kind="docker-desktop")  # Docker Desktop's 2 GB default


def plan(cores, worker, executor, driver, daemon, shuffle, icores, imem):
    return dict(zip(SIZING, (cores, worker, executor, driver, daemon, shuffle, icores, imem)))


# --------------------------------------------------------------------------- sizes

@pytest.mark.parametrize("text, mib", [
    ("4g", 4096), ("4G", 4096), ("1536m", 1536), ("1536M", 1536), ("10gb", 10240),
    ("512mb", 512), ("4096", 4096), (" 3g\r", 3072),
])
def test_parse_size_reads_spark_style_sizes(text, mib):
    assert r.parse_size_mib(text) == mib


@pytest.mark.parametrize("text", ["", "10gb x", "-1g", "1.5g", "0", "0g", "abc", "4k", "4t"])
def test_parse_size_rejects_anything_else(text):
    with pytest.raises(ValueError):
        r.parse_size_mib(text)


@pytest.mark.parametrize("mib, text", [(9216, "9g"), (8704, "8704m"), (512, "512m"), (1024, "1g")])
def test_format_uses_whole_gigabytes_when_it_can(mib, text):
    assert r.format_mib(mib) == text


# --------------------------------------------------------------------------- auto sizing

@pytest.mark.parametrize("host, expected", [
    (SERVER, plan("3", "2560m", "2g", "1g", "512m", "6", "1", "512m")),
    (LAPTOP_DD, plan("12", "7680m", "6g", "2304m", "1g", "24", "3", "1536m")),
    (LAPTOP_LINUX, plan("12", "8g", "6400m", "2816m", "1g", "24", "3", "1792m")),
    (LAPTOP_DD_TODAY, plan("12", "1g", "768m", "1g", "512m", "24", "3", "512m")),
], ids=["server-linux-12g", "laptop-docker-desktop-20g", "laptop-linux-32g", "laptop-docker-desktop-2g"])
def test_auto_plan_fits_the_machine(host, expected):
    assert r.auto_plan(host) == expected


def test_auto_plan_uses_the_given_budget_instead_of_measuring():
    assert r.auto_plan(LAPTOP_LINUX, cpus=4, memory_mib=8192) == plan("4", "3584m", "2816m", "1g", "512m", "8", "1", "768m")


@pytest.mark.parametrize("cpus, cores", [(1, "1"), (2, "1"), (4, "3"), (8, "6"), (16, "12")])
def test_auto_plan_leaves_cpu_for_the_os(cpus, cores):
    assert r.auto_plan(r.Host(cpus=cpus, memory_mib=16384, kind="linux"))["SPARK_WORKER_CORES"] == cores


@pytest.mark.parametrize("name", sorted(r.PROFILES))
def test_profiles_fit_an_executor_in_the_worker(name):
    p = r.PROFILES[name]
    assert set(p) == set(SIZING)
    assert r.parse_size_mib(p["SPARK_EXECUTOR_MEMORY"]) <= r.parse_size_mib(p["SPARK_WORKER_MEMORY"])


def test_server_profile_keeps_the_server_sizes():
    assert r.PROFILES["server-12g"] == plan("3", "4g", "3g", "1536m", "512m", "6", "1", "1g")


def test_laptop_profile_fits_docker_desktop_with_an_interactive_session():
    assert r.resolve({}, {"FINAIMINE_PROFILE": "laptop-32g"}, LAPTOP_DD).warnings == []


def test_laptop_profile_is_the_balanced_share():
    assert r.PROFILES["laptop-32g"] == plan("12", "9g", "7g", "3g", "1g", "24", "4", "1536m")


# --------------------------------------------------------------------------- precedence

def test_auto_is_the_default_profile():
    res = r.resolve({}, {}, SERVER)
    assert res.profile == "auto"
    assert res.values == r.auto_plan(SERVER)
    assert set(res.sources.values()) == {"auto"}


def test_runtime_env_beats_the_image_default():
    res = r.resolve({"SPARK_WORKER_MEMORY": "5g"}, {"SPARK_WORKER_MEMORY": "6g"}, SERVER)
    assert (res.values["SPARK_WORKER_MEMORY"], res.sources["SPARK_WORKER_MEMORY"]) == ("5g", "env")


def test_image_default_beats_the_profile():
    res = r.resolve({}, {"SPARK_WORKER_MEMORY": "6g", "FINAIMINE_PROFILE": "server-12g"}, SERVER)
    assert (res.values["SPARK_WORKER_MEMORY"], res.sources["SPARK_WORKER_MEMORY"]) == ("6g", "image")
    assert (res.values["SPARK_WORKER_CORES"], res.sources["SPARK_WORKER_CORES"]) == ("3", "profile server-12g")


@pytest.mark.parametrize("blank", ["", "  ", "\r"])
def test_blank_values_count_as_not_set(blank):
    res = r.resolve({"SPARK_WORKER_MEMORY": blank, "FINAIMINE_PROFILE": blank},
                    {"SPARK_WORKER_MEMORY": "6g", "FINAIMINE_PROFILE": "server-12g"}, SERVER)
    assert res.profile == "server-12g"
    assert res.values["SPARK_WORKER_MEMORY"] == "6g"


def test_runtime_profile_beats_the_image_profile():
    res = r.resolve({"FINAIMINE_PROFILE": "Laptop-32G"}, {"FINAIMINE_PROFILE": "server-12g"}, LAPTOP_DD)
    assert res.profile == "laptop-32g"
    assert res.values == r.PROFILES["laptop-32g"]


def test_named_profile_ignores_the_auto_budget():
    res = r.resolve({"FINAIMINE_PROFILE": "laptop-32g", "FINAIMINE_CPUS": "2", "FINAIMINE_MEMORY": "4g"}, {}, LAPTOP_DD)
    assert res.values == r.PROFILES["laptop-32g"]


def test_auto_profile_uses_the_budget():
    res = r.resolve({"FINAIMINE_CPUS": "4", "FINAIMINE_MEMORY": "8g"}, {}, LAPTOP_LINUX)
    assert res.values == r.auto_plan(LAPTOP_LINUX, cpus=4, memory_mib=8192)


def test_explicit_sizes_are_normalised():
    res = r.resolve({"SPARK_DRIVER_MEMORY": "4096M", "SPARK_WORKER_CORES": " 5 "}, {}, SERVER)
    assert (res.values["SPARK_DRIVER_MEMORY"], res.values["SPARK_WORKER_CORES"]) == ("4g", "5")


def test_named_profile_needs_no_host():
    assert r.resolve({"FINAIMINE_PROFILE": "server-12g"}, {}, None).values == r.PROFILES["server-12g"]


# --------------------------------------------------------------------------- errors name the variable

@pytest.mark.parametrize("env, var", [
    ({"FINAIMINE_PROFILE": "bogus"}, "FINAIMINE_PROFILE"),
    ({"SPARK_WORKER_MEMORY": "10gb x"}, "SPARK_WORKER_MEMORY"),
    ({"SPARK_WORKER_CORES": "0"}, "SPARK_WORKER_CORES"),
    ({"SPARK_SHUFFLE_PARTITIONS": "many"}, "SPARK_SHUFFLE_PARTITIONS"),
    ({"FINAIMINE_MEMORY": "lots"}, "FINAIMINE_MEMORY"),
    ({"FINAIMINE_CPUS": "-2"}, "FINAIMINE_CPUS"),
])
def test_bad_settings_stop_with_the_variable_name(env, var):
    with pytest.raises(ValueError, match=var):
        r.resolve(env, {}, SERVER)


def test_bad_image_default_names_the_variable():
    with pytest.raises(ValueError, match="SPARK_DAEMON_MEMORY"):
        r.resolve({}, {"SPARK_DAEMON_MEMORY": "big"}, SERVER)


# --------------------------------------------------------------------------- warnings

def test_too_little_docker_desktop_memory_is_reported():
    res = r.resolve({}, {}, LAPTOP_DD_TODAY)
    assert any("Docker Desktop" in w and "Memory" in w for w in res.warnings)


def test_too_little_linux_memory_is_reported():
    res = r.resolve({"FINAIMINE_PROFILE": "laptop-32g"}, {}, SERVER)
    assert any("FINAIMINE_PROFILE=auto" in w for w in res.warnings)


def test_executor_bigger_than_worker_is_reported():
    res = r.resolve({"SPARK_EXECUTOR_MEMORY": "6g", "SPARK_WORKER_MEMORY": "4g"}, {}, LAPTOP_LINUX)
    assert any("SPARK_EXECUTOR_MEMORY" in w for w in res.warnings)


@pytest.mark.parametrize("host, profile", [(LAPTOP_DD, "laptop-32g"), (SERVER, "server-12g"),
                                           (LAPTOP_DD, "auto"), (SERVER, "auto"), (LAPTOP_LINUX, "auto")])
def test_a_fitting_plan_has_no_warnings(host, profile):
    assert r.resolve({"FINAIMINE_PROFILE": profile}, {}, host).warnings == []


# --------------------------------------------------------------------------- host detection

def fake_root(tmp_path: Path, osrelease="6.8.0-45-generic", mem_mib=11878, files=None) -> Path:
    root = tmp_path / "root"
    entries = {
        "proc/sys/kernel/osrelease": osrelease + "\n",
        "proc/meminfo": f"MemTotal:       {mem_mib * 1024} kB\nMemFree:         1000 kB\n",
        **(files or {}),
    }
    for rel, text in entries.items():
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    return root


@pytest.mark.parametrize("osrelease, kind", [
    ("6.8.0-45-generic", "linux"),
    ("7.0.14-linuxkit", "docker-desktop"),
    ("6.6.87.2-microsoft-standard-WSL2", "docker-desktop"),
])
def test_detect_host_tells_docker_desktop_from_linux(tmp_path, osrelease, kind):
    host = r.detect_host(fake_root(tmp_path, osrelease=osrelease), cpu_count=4)
    assert host == r.Host(cpus=4, memory_mib=11878, kind=kind)


def test_detect_host_without_limits_sees_the_whole_machine(tmp_path):
    root = fake_root(tmp_path, files={"sys/fs/cgroup/memory.max": "max\n", "sys/fs/cgroup/cpu.max": "max 100000\n"})
    assert r.detect_host(root, cpu_count=16) == r.Host(cpus=16, memory_mib=11878, kind="linux")


def test_detect_host_honours_cgroup_v2_limits(tmp_path):
    root = fake_root(tmp_path, mem_mib=31950, files={
        "sys/fs/cgroup/memory.max": f"{8 * 1024 ** 3}\n", "sys/fs/cgroup/cpu.max": "250000 100000\n"})
    assert r.detect_host(root, cpu_count=16) == r.Host(cpus=3, memory_mib=8192, kind="linux")


def test_detect_host_honours_cgroup_v1_limits(tmp_path):
    root = fake_root(tmp_path, mem_mib=31950, files={
        "sys/fs/cgroup/memory/memory.limit_in_bytes": f"{4 * 1024 ** 3}\n",
        "sys/fs/cgroup/cpu/cpu.cfs_quota_us": "150000\n",
        "sys/fs/cgroup/cpu/cpu.cfs_period_us": "100000\n"})
    assert r.detect_host(root, cpu_count=16) == r.Host(cpus=2, memory_mib=4096, kind="linux")


def test_detect_host_ignores_cgroup_v1_unlimited(tmp_path):
    root = fake_root(tmp_path, files={
        "sys/fs/cgroup/memory/memory.limit_in_bytes": "9223372036854771712\n",
        "sys/fs/cgroup/cpu/cpu.cfs_quota_us": "-1\n",
        "sys/fs/cgroup/cpu/cpu.cfs_period_us": "100000\n"})
    assert r.detect_host(root, cpu_count=4) == r.Host(cpus=4, memory_mib=11878, kind="linux")


def test_detect_host_outside_a_linux_container_says_so(tmp_path):
    with pytest.raises(RuntimeError, match="meminfo"):
        r.detect_host(tmp_path / "empty", cpu_count=4)


# --------------------------------------------------------------------------- build defaults file

def test_build_defaults_file_is_read_and_cleaned(tmp_path):
    path = tmp_path / "build.env"
    path.write_bytes(b"# from --build-arg\r\nFINAIMINE_PROFILE=laptop-32g\r\nSPARK_WORKER_CORES=\r\n\r\n")
    assert r.read_build_defaults(path) == {"FINAIMINE_PROFILE": "laptop-32g", "SPARK_WORKER_CORES": ""}


def test_missing_build_defaults_file_means_none(tmp_path):
    assert r.read_build_defaults(tmp_path / "nope.env") == {}


# --------------------------------------------------------------------------- command line

def exports(stdout: str) -> dict:
    out = {}
    for line in stdout.splitlines():
        word, assignment = shlex.split(line)
        assert word == "export"
        name, value = assignment.split("=", 1)
        out[name] = value
    return out


def sizing_exports(stdout: str) -> dict:
    return {k: v for k, v in exports(stdout).items() if k in SIZING}


def test_shell_mode_exports_the_plan_and_summarises_it(tmp_path, capsys):
    root = fake_root(tmp_path, osrelease="7.0.14-linuxkit", mem_mib=19968)
    code = r.main(["--shell"], env={"FINAIMINE_PROFILE": "laptop-32g"}, build_file=tmp_path / "none.env",
                  root=root, cpu_count=12)
    out, err = capsys.readouterr()
    assert code == 0
    assert sizing_exports(out) == r.PROFILES["laptop-32g"]
    assert "laptop-32g" in err and "docker-desktop" in err and "WARNING" not in err


def test_shell_mode_prints_warnings_but_still_exports(tmp_path, capsys):
    root = fake_root(tmp_path, osrelease="7.0.14-linuxkit", mem_mib=1961)
    code = r.main(["--shell"], env={}, build_file=tmp_path / "none.env", root=root, cpu_count=16)
    out, err = capsys.readouterr()
    assert code == 0
    assert set(sizing_exports(out)) == set(SIZING)
    assert "WARNING" in err


def test_values_the_entrypoint_exported_keep_their_real_source(tmp_path, capsys):
    # `docker compose run … python -m config.resources` runs after the entrypoint has exported the sizes.
    root = fake_root(tmp_path, osrelease="7.0.14-linuxkit", mem_mib=19968)
    build = tmp_path / "build.env"
    build.write_text("FINAIMINE_PROFILE=laptop-32g\nSPARK_DAEMON_MEMORY=768m\n", encoding="utf-8")
    env = {"SPARK_DRIVER_MEMORY": "2g"}
    assert r.main(["--shell"], env=env, build_file=build, root=root, cpu_count=12) == 0
    after_entrypoint = {**env, **exports(capsys.readouterr().out)}

    res = r.resolve(after_entrypoint, r.read_build_defaults(build), LAPTOP_DD)
    assert res.values == {**r.PROFILES["laptop-32g"], "SPARK_DRIVER_MEMORY": "2g", "SPARK_DAEMON_MEMORY": "768m"}
    assert res.sources["SPARK_DRIVER_MEMORY"] == "env"
    assert res.sources["SPARK_DAEMON_MEMORY"] == "image"
    assert res.sources["SPARK_WORKER_CORES"] == "profile laptop-32g"


def test_a_value_changed_after_the_entrypoint_counts_as_set(tmp_path, capsys):
    root = fake_root(tmp_path, osrelease="7.0.14-linuxkit", mem_mib=19968)
    assert r.main(["--shell"], env={"FINAIMINE_PROFILE": "laptop-32g"}, build_file=tmp_path / "none.env",
                  root=root, cpu_count=12) == 0
    after = {"FINAIMINE_PROFILE": "laptop-32g", **exports(capsys.readouterr().out), "SPARK_WORKER_CORES": "4"}
    res = r.resolve(after, {}, LAPTOP_DD)
    assert (res.values["SPARK_WORKER_CORES"], res.sources["SPARK_WORKER_CORES"]) == ("4", "env")


def test_shell_mode_fails_on_a_bad_setting_without_exporting(tmp_path, capsys):
    code = r.main(["--shell"], env={"SPARK_WORKER_MEMORY": "huge"}, build_file=tmp_path / "none.env",
                  root=fake_root(tmp_path), cpu_count=4)
    out, err = capsys.readouterr()
    assert code != 0 and out == "" and "SPARK_WORKER_MEMORY" in err


def test_check_mode_validates_the_build_defaults(tmp_path, capsys):
    good, bad = tmp_path / "good.env", tmp_path / "bad.env"
    good.write_text("FINAIMINE_PROFILE=server-12g\nSPARK_WORKER_MEMORY=5g\nFINAIMINE_CPUS=\n", encoding="utf-8")
    bad.write_text("FINAIMINE_PROFILE=bogus\n", encoding="utf-8")
    assert r.main(["--check"], env={}, build_file=good) == 0
    assert r.main(["--check"], env={}, build_file=bad) != 0
    assert "FINAIMINE_PROFILE" in capsys.readouterr().err


def test_default_mode_prints_a_table_with_sources(tmp_path, capsys):
    build = tmp_path / "build.env"
    build.write_text("SPARK_DRIVER_MEMORY=2g\n", encoding="utf-8")
    code = r.main([], env={"SPARK_WORKER_CORES": "5"}, build_file=build, root=fake_root(tmp_path), cpu_count=4)
    out = capsys.readouterr().out
    assert code == 0
    for var in SIZING:
        assert var in out
    assert "env" in out and "image" in out and "auto" in out
