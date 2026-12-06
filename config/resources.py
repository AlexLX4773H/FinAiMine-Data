"""
FinAiMine-Data — Spark sizing for the machine a container runs on.

Every container's entrypoint runs `python -m config.resources --shell` and exports the result, so the
Spark master, worker, history server and the job app all agree on the same numbers.

For each sizing variable the first of these that is set wins (empty = not set):
  1. the runtime environment (.env, compose `environment`, the CasaOS settings form)
  2. the image's build defaults (/etc/finaimine/build.env, written from `docker build --build-arg`)
  3. FINAIMINE_PROFILE (runtime, then build default, then "auto"):
       server-12g / laptop-32g = fixed sizes; auto = measured from this host and OS.

Standard library only, and it never imports config.settings (which creates folders and reads .env).
"""

import argparse
import math
import os
import re
import shlex
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Mapping, Optional

SIZING_VARS = (
    "SPARK_WORKER_CORES",
    "SPARK_WORKER_MEMORY",
    "SPARK_EXECUTOR_MEMORY",
    "SPARK_DRIVER_MEMORY",
    "SPARK_DAEMON_MEMORY",
    "SPARK_SHUFFLE_PARTITIONS",
    # Notebooks and the SQL editor: a local[N] Spark of their own (NEW_PLAN_04).
    "INTERACTIVE_SPARK_CORES",
    "INTERACTIVE_SPARK_MEMORY",
)
MEMORY_VARS = {"SPARK_WORKER_MEMORY", "SPARK_EXECUTOR_MEMORY", "SPARK_DRIVER_MEMORY", "SPARK_DAEMON_MEMORY",
               "INTERACTIVE_SPARK_MEMORY"}
BUILD_DEFAULTS_PATH = Path("/etc/finaimine/build.env")
# Set by `--shell`: "VAR=value ..." for the sizes the entrypoint derived (not given in the environment), so a
# later run in the same container still reports where each value really came from.
SIZED_MARKER = "FINAIMINE_SIZED"

PROFILES: Dict[str, Dict[str, str]] = {
    # The CasaOS server: i5-4590T, 4 cores, 12 GB with ~3 GB used by other apps.
    "server-12g": {
        "SPARK_WORKER_CORES": "3",
        "SPARK_WORKER_MEMORY": "4g",
        "SPARK_EXECUTOR_MEMORY": "3g",
        "SPARK_DRIVER_MEMORY": "1536m",
        "SPARK_DAEMON_MEMORY": "512m",
        "SPARK_SHUFFLE_PARTITIONS": "6",
        "INTERACTIVE_SPARK_CORES": "1",
        "INTERACTIVE_SPARK_MEMORY": "1g",
    },
    # The laptop: i9-9980HK (8 cores / 16 threads), 32 GB; Docker Desktop set to 20 GB and 12 CPUs.
    "laptop-32g": {
        "SPARK_WORKER_CORES": "12",
        "SPARK_WORKER_MEMORY": "9g",
        "SPARK_EXECUTOR_MEMORY": "7g",
        "SPARK_DRIVER_MEMORY": "3g",
        "SPARK_DAEMON_MEMORY": "1g",
        "SPARK_SHUFFLE_PARTITIONS": "24",
        # 1536m is what fits beside a running job in Docker Desktop's 20 GB.
        "INTERACTIVE_SPARK_CORES": "4",
        "INTERACTIVE_SPARK_MEMORY": "1536m",
    },
}

_SIZE_RE = re.compile(r"^(\d+)\s*(?:([mg])b?)?$", re.IGNORECASE)


@dataclass(frozen=True)
class Host:
    cpus: int
    memory_mib: int
    kind: str  # "docker-desktop" (a VM on Windows/macOS) or "linux" (a real host)


@dataclass
class Resolution:
    profile: str
    values: Dict[str, str]
    sources: Dict[str, str]
    warnings: List[str] = field(default_factory=list)


# --------------------------------------------------------------------------- sizes

def parse_size_mib(text: str) -> int:
    """'4g' / '1536m' / '10gb' / '4096' (MiB) -> MiB. Raises ValueError otherwise."""
    match = _SIZE_RE.match(str(text).strip())
    if not match:
        raise ValueError(f"not a size like 4g or 1536m: {text!r}")
    number, unit = int(match.group(1)), (match.group(2) or "m").lower()
    mib = number * 1024 if unit == "g" else number
    if mib < 1:
        raise ValueError(f"size must be more than zero: {text!r}")
    return mib


def format_mib(mib: int) -> str:
    return f"{mib // 1024}g" if mib % 1024 == 0 else f"{mib}m"


def _floor_to(value: float, step: int) -> int:
    return int(math.floor(value / step)) * step


# --------------------------------------------------------------------------- auto sizing

def auto_plan(host: Host, cpus: Optional[int] = None, memory_mib: Optional[int] = None) -> Dict[str, str]:
    """Sizes for this host. cpus / memory_mib (FINAIMINE_CPUS / FINAIMINE_MEMORY) replace the measured budget."""
    if memory_mib is None:
        # Docker Desktop's VM is already FinAiMine's slice of the PC; a Linux host also runs the OS and other apps.
        share = 0.85 if host.kind == "docker-desktop" else 0.60
        memory_mib = int(host.memory_mib * share)
    if cpus is None:
        # Leave CPU for the OS, the driver and (on a laptop) the fans.
        cpus = max(1, min(host.cpus - 1, round(host.cpus * 0.75)))

    daemon = 1024 if memory_mib >= 16384 else 512
    driver = min(4096, max(1024, _floor_to(memory_mib * 0.15, 256)))
    # One interactive session (a notebook or the SQL editor) may run next to a job.
    interactive = max(512, min(3072, _floor_to(memory_mib * 0.10, 256)))
    # 2 x driver: the driver container also holds the job's Python/pandas next to its JVM.
    worker = max(1024, _floor_to(memory_mib - 3 * daemon - 2 * driver - interactive, 512))
    executor = max(512, _floor_to(worker * 0.8, 256))
    return {
        "SPARK_WORKER_CORES": str(cpus),
        "SPARK_WORKER_MEMORY": format_mib(worker),
        "SPARK_EXECUTOR_MEMORY": format_mib(executor),
        "SPARK_DRIVER_MEMORY": format_mib(driver),
        "SPARK_DAEMON_MEMORY": format_mib(daemon),
        "SPARK_SHUFFLE_PARTITIONS": str(2 * cpus),
        "INTERACTIVE_SPARK_CORES": str(max(1, cpus // 4)),
        "INTERACTIVE_SPARK_MEMORY": format_mib(interactive),
    }


# --------------------------------------------------------------------------- settings

def _clean(value: Optional[str]) -> str:
    return (value or "").strip()


def _derived(env: Mapping[str, str]) -> Dict[str, str]:
    """The sizes an earlier `--shell` derived and exported into this environment."""
    pairs = (item.split("=", 1) for item in _clean(env.get(SIZED_MARKER)).split() if "=" in item)
    return {name: value for name, value in pairs}


def _pick(name: str, env: Mapping[str, str], build: Mapping[str, str]):
    """(value, source) from the runtime env, else the image's build defaults; ("", "") when neither is set."""
    value = _clean(env.get(name))
    if value and _derived(env).get(name) != value:
        return value, "env"
    value = _clean(build.get(name))
    if value:
        return value, "image"
    return "", ""


def _where(source: str) -> str:
    return " (image build default)" if source == "image" else ""


def _positive_int(name: str, value: str, source: str) -> int:
    try:
        number = int(value)
    except ValueError:
        number = 0
    if number < 1:
        raise ValueError(f"{name}{_where(source)} must be a whole number of at least 1, not {value!r}")
    return number


def _size(name: str, value: str, source: str) -> int:
    try:
        return parse_size_mib(value)
    except ValueError:
        raise ValueError(f"{name}{_where(source)} must be a size like 4g or 1536m, not {value!r}") from None


def _normalise(name: str, value: str, source: str) -> str:
    if name in MEMORY_VARS:
        return format_mib(_size(name, value, source))
    return str(_positive_int(name, value, source))


def _profile_name(env: Mapping[str, str], build: Mapping[str, str]) -> str:
    value, source = _pick("FINAIMINE_PROFILE", env, build)
    profile = value.lower() or "auto"
    if profile != "auto" and profile not in PROFILES:
        choices = ", ".join(["auto", *sorted(PROFILES)])
        raise ValueError(f"FINAIMINE_PROFILE{_where(source)} must be one of {choices}, not {value!r}")
    return profile


def validate(env: Mapping[str, str], build: Mapping[str, str]) -> None:
    """Raise ValueError (naming the variable) for any bad setting; measures nothing."""
    _profile_name(env, build)
    for name in SIZING_VARS:
        value, source = _pick(name, env, build)
        if value:
            _normalise(name, value, source)
    for name, check in (("FINAIMINE_CPUS", _positive_int), ("FINAIMINE_MEMORY", _size)):
        value, source = _pick(name, env, build)
        if value:
            check(name, value, source)


def resolve(env: Mapping[str, str], build: Mapping[str, str], host: Optional[Host]) -> Resolution:
    """The sizes to export, where each one came from, and any warnings. host may be None for a named profile."""
    validate(env, build)
    profile = _profile_name(env, build)

    explicit = {}
    for name in SIZING_VARS:
        value, source = _pick(name, env, build)
        if value:
            explicit[name] = (_normalise(name, value, source), source)

    if profile != "auto":
        base, base_source = PROFILES[profile], f"profile {profile}"
    elif len(explicit) == len(SIZING_VARS):
        base, base_source = {}, "auto"
    else:
        if host is None:
            raise ValueError("FINAIMINE_PROFILE=auto needs the host's CPUs and memory")
        cpus, _ = _pick("FINAIMINE_CPUS", env, build)
        memory, _ = _pick("FINAIMINE_MEMORY", env, build)
        base = auto_plan(host, cpus=int(cpus) if cpus else None,
                         memory_mib=parse_size_mib(memory) if memory else None)
        base_source = "auto"

    values, sources = {}, {}
    for name in SIZING_VARS:
        if name in explicit:
            values[name], sources[name] = explicit[name]
        else:
            values[name], sources[name] = base[name], base_source

    return Resolution(profile=profile, values=values, sources=sources, warnings=_warnings(values, host))


def _warnings(values: Mapping[str, str], host: Optional[Host]) -> List[str]:
    mib = {name: parse_size_mib(values[name]) for name in MEMORY_VARS}
    out = []
    if mib["SPARK_EXECUTOR_MEMORY"] > mib["SPARK_WORKER_MEMORY"]:
        out.append(
            f"SPARK_EXECUTOR_MEMORY ({values['SPARK_EXECUTOR_MEMORY']}) is bigger than SPARK_WORKER_MEMORY "
            f"({values['SPARK_WORKER_MEMORY']}): Spark jobs will wait for an executor that never starts. "
            "Lower SPARK_EXECUTOR_MEMORY or raise SPARK_WORKER_MEMORY."
        )
    if host is not None:
        need = (3 * mib["SPARK_DAEMON_MEMORY"] + 2 * mib["SPARK_DRIVER_MEMORY"] + mib["SPARK_WORKER_MEMORY"]
                + mib["INTERACTIVE_SPARK_MEMORY"])
        if need > host.memory_mib:
            seen, wanted = _gb(host.memory_mib), _gb(need)
            if host.kind == "docker-desktop":
                fix = ("raise Docker Desktop -> Settings -> Resources -> Memory "
                       "(20 GB on a 32 GB PC), or set FINAIMINE_PROFILE=auto")
            else:
                fix = "lower the SPARK_* sizes, or set FINAIMINE_PROFILE=auto"
            out.append(f"FinAiMine may need about {wanted} while a job runs, but this machine gives Docker "
                       f"{seen}: {fix}.")
    return out


def _gb(mib: int) -> str:
    return f"{mib / 1024:.1f} GB"


# --------------------------------------------------------------------------- host detection

def _read(path: Path) -> Optional[str]:
    try:
        return path.read_text(encoding="utf-8").strip()
    except OSError:
        return None


def _default_cpu_count() -> int:
    if hasattr(os, "sched_getaffinity"):
        return len(os.sched_getaffinity(0))
    return os.cpu_count() or 1


def detect_host(root: Path = Path("/"), cpu_count: Optional[int] = None) -> Host:
    """CPUs and memory this container may use (cgroup limits included), and whether it's a Docker Desktop VM."""
    meminfo = _read(root / "proc/meminfo")
    match = re.search(r"^MemTotal:\s+(\d+)\s*kB", meminfo or "", re.MULTILINE)
    if not match:
        raise RuntimeError(f"can't read {root / 'proc/meminfo'}: run this inside the Linux container")
    memory_mib = int(match.group(1)) // 1024

    cgroup = root / "sys/fs/cgroup"
    for limit_file in (cgroup / "memory.max", cgroup / "memory/memory.limit_in_bytes"):
        limit = _read(limit_file)
        if limit and limit.isdigit():
            memory_mib = min(memory_mib, int(limit) // (1024 * 1024))

    cpus = cpu_count if cpu_count is not None else _default_cpu_count()
    quota = period = None
    cpu_max = _read(cgroup / "cpu.max")
    if cpu_max:
        parts = cpu_max.split()
        if len(parts) == 2 and parts[0].isdigit() and parts[1].isdigit():
            quota, period = int(parts[0]), int(parts[1])
    else:
        q, p = _read(cgroup / "cpu/cpu.cfs_quota_us"), _read(cgroup / "cpu/cpu.cfs_period_us")
        if q and p and q.isdigit() and p.isdigit():
            quota, period = int(q), int(p)
    if quota and period:
        cpus = min(cpus, max(1, math.ceil(quota / period)))

    osrelease = (_read(root / "proc/sys/kernel/osrelease") or "").lower()
    kind = "docker-desktop" if re.search(r"linuxkit|microsoft|wsl", osrelease) else "linux"
    return Host(cpus=cpus, memory_mib=memory_mib, kind=kind)


# --------------------------------------------------------------------------- build defaults

def read_build_defaults(path: Path = BUILD_DEFAULTS_PATH) -> Dict[str, str]:
    """KEY=value lines written by the Dockerfile from --build-arg; {} when the file isn't there."""
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError:
        return {}
    out = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        out[key.strip()] = value.strip()
    return out


# --------------------------------------------------------------------------- command line

def _summary(res: Resolution, host: Host) -> str:
    v = res.values
    label = f"profile {res.profile}" if res.profile != "auto" else "auto"
    return (f"finaimine: {host.kind}, {host.cpus} CPUs, {_gb(host.memory_mib)} seen -> {label}: "
            f"worker {v['SPARK_WORKER_CORES']} cores / {v['SPARK_WORKER_MEMORY']}, "
            f"executor {v['SPARK_EXECUTOR_MEMORY']}, driver {v['SPARK_DRIVER_MEMORY']}, "
            f"daemons {v['SPARK_DAEMON_MEMORY']}, {v['SPARK_SHUFFLE_PARTITIONS']} shuffle partitions")


def main(argv=None, env: Optional[Mapping[str, str]] = None, build_file: Path = BUILD_DEFAULTS_PATH,
         root: Path = Path("/"), cpu_count: Optional[int] = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m config.resources",
                                     description="Show (or export) the Spark sizes for this machine.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--shell", action="store_true", help="print `export` lines for the entrypoint")
    mode.add_argument("--check", action="store_true", help="only validate the settings (used by docker build)")
    args = parser.parse_args(argv)
    env = os.environ if env is None else env
    build = read_build_defaults(build_file)

    try:
        if args.check:
            validate(env, build)
            print(f"finaimine: sizing settings OK (profile {_profile_name(env, build)})", file=sys.stderr)
            return 0
        host = detect_host(root, cpu_count=cpu_count)
        res = resolve(env, build, host)
    except (ValueError, RuntimeError) as e:
        print(f"finaimine: {e}", file=sys.stderr)
        return 2

    if args.shell:
        for name in SIZING_VARS:
            print(f"export {name}={shlex.quote(res.values[name])}")
        derived = " ".join(f"{n}={res.values[n]}" for n in SIZING_VARS if res.sources[n] != "env")
        print(f"export {SIZED_MARKER}={shlex.quote(derived)}")
        print(_summary(res, host), file=sys.stderr)
        for warning in res.warnings:
            print(f"finaimine: WARNING: {warning}", file=sys.stderr)
        return 0

    print(f"Host: {host.kind}, {host.cpus} CPUs, {_gb(host.memory_mib)} memory")
    print(f"Profile: {res.profile}\n")
    print(f"{'Setting':<26} {'Value':<8} Source")
    for name in SIZING_VARS:
        print(f"{name:<26} {res.values[name]:<8} {res.sources[name]}")
    for warning in res.warnings:
        print(f"\nWARNING: {warning}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
