"""Parse per-job markers written by run_pipeline.py into step states and log slices.

Pure functions with no web dependencies.
"""

import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Collection, Dict, List, Optional, Sequence, Tuple, Union

from jobrunner.labels import NOT_STARTED, STATUS_LABELS

_ACTIVE = ("QUEUED", "RUNNING")
_ENDED_FALLBACK = ("FAILED", "CANCELLED", "TIMED_OUT")

_TS_RE = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}),(\d{3}) \[")
_START_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}),(\d{3}) \[INFO\] >>> JOB ([a-z0-9_]+)$"
)
_END_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}),(\d{3}) \[INFO\] <<< JOB ([a-z0-9_]+) (done|failed)$"
)


@dataclass(frozen=True)
class StepState:
    number: int
    id: str
    title: str
    description: str
    status: str  # WAITING, RUNNING, SUCCEEDED, FAILED, CANCELLED, TIMED_OUT, SKIPPED
    icon: str
    label: str
    css: str
    started_at: Optional[datetime]
    duration_s: Optional[int]
    duration_text: str
    line_start: Optional[int]  # inclusive 0-based line index, None if never started
    line_end: Optional[int]  # exclusive line index, None means through end of log
    started: bool  # True when the job has a log section to show


@dataclass(frozen=True)
class ParsedRunSteps:
    has_markers: bool
    steps: List[StepState]

    def by_id(self, job_id: str) -> Optional[StepState]:
        for step in self.steps:
            if step.id == job_id:
                return step
        return None


def _parse_ts(date_time: str, millis: str) -> datetime:
    return datetime.strptime(f"{date_time}.{millis}", "%Y-%m-%d %H:%M:%S.%f")


def _parse_iso_utc(iso: Optional[str]) -> Optional[datetime]:
    if not iso:
        return None
    dt = datetime.fromisoformat(iso)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def format_duration_s(secs: Optional[int]) -> str:
    if secs is None:
        return "—"
    secs = max(0, int(secs))
    hours, rest = divmod(secs, 3600)
    minutes, seconds = divmod(rest, 60)
    if hours:
        return f"{hours}h {minutes:02d}m"
    if minutes:
        return f"{minutes}m {seconds:02d}s"
    return f"{seconds}s"


def parse_start_marker(line: str, valid_ids: Collection[str]) -> Optional[Tuple[datetime, str]]:
    """Return (timestamp, job_id) when `line` is a whole-line start marker for one of `valid_ids`."""
    match = _START_RE.match(line.rstrip("\r\n"))
    if match is None or match.group(3) not in valid_ids:
        return None
    return _parse_ts(match.group(1), match.group(2)), match.group(3)


def parse_end_marker(line: str, valid_ids: Collection[str]) -> Optional[Tuple[datetime, str, str]]:
    """Return (timestamp, job_id, outcome) when `line` is a whole-line end marker for one of `valid_ids`."""
    match = _END_RE.match(line.rstrip("\r\n"))
    if match is None or match.group(3) not in valid_ids:
        return None
    return _parse_ts(match.group(1), match.group(2)), match.group(3), match.group(4)


def _decode_lines(source: Union[bytes, str, Sequence[str]]) -> List[str]:
    if isinstance(source, bytes):
        return source.decode("utf-8", errors="replace").splitlines()
    if isinstance(source, str):
        return source.splitlines()
    return [line.rstrip("\r\n") for line in source]


def read_log_lines(log_path: Union[str, Path]) -> List[str]:
    """Read lines from a log file; missing or unreadable files return an empty list."""
    path = Path(log_path)
    try:
        if not path.is_file():
            return []
        return path.read_bytes().decode("utf-8", errors="replace").splitlines()
    except OSError:
        return []


def _reference_log_time(
    first_log_dt: Optional[datetime],
    run_started_at: Optional[str],
    ref_utc: Optional[datetime],
) -> Optional[datetime]:
    """Map a UTC reference time onto the container's naive local log clock."""
    if first_log_dt is None:
        return None
    started_utc = _parse_iso_utc(run_started_at)
    if started_utc is None or ref_utc is None:
        return datetime.now()
    return first_log_dt + (ref_utc - started_utc)


def parse_run_steps(
    log_data: Union[bytes, str, Sequence[str]],
    step_specs: Sequence[object],
    run_status: str,
    *,
    run_started_at: Optional[str] = None,
    run_finished_at: Optional[str] = None,
    now: Optional[datetime] = None,
) -> ParsedRunSteps:
    """Compute each step's state, timing and log slice from a built-in pipeline log."""
    lines = _decode_lines(log_data)
    ids = [spec.id for spec in step_specs]
    valid_ids = set(ids)
    index_by_id = {job_id: idx for idx, job_id in enumerate(ids)}

    starts: Dict[str, Tuple[int, datetime]] = {}
    ends: Dict[str, Tuple[int, datetime, str]] = {}
    first_log_dt: Optional[datetime] = None
    last_started_id: Optional[str] = None

    for line_no, raw in enumerate(lines):
        line = raw.rstrip("\r\n")
        if first_log_dt is None:
            ts_match = _TS_RE.match(line)
            if ts_match is not None:
                first_log_dt = _parse_ts(ts_match.group(1), ts_match.group(2))
        start = parse_start_marker(line, valid_ids)
        if start is not None:
            dt, job_id = start
            if job_id not in starts:
                starts[job_id] = (line_no, dt)
                last_started_id = job_id
            continue
        end = parse_end_marker(line, valid_ids)
        if end is not None:
            dt, job_id, outcome = end
            if job_id in starts and job_id not in ends:
                ends[job_id] = (line_no, dt, outcome)

    has_markers = bool(starts)
    run_active = run_status in _ACTIVE
    last_started_idx = max((index_by_id[jid] for jid in starts), default=-1)
    now_utc = now if now is not None else datetime.now(timezone.utc)
    if now_utc.tzinfo is None:
        now_utc = now_utc.replace(tzinfo=timezone.utc)
    else:
        now_utc = now_utc.astimezone(timezone.utc)
    finished_utc = _parse_iso_utc(run_finished_at)
    ref_utc = now_utc if run_active else (finished_utc or now_utc)
    ref_log_dt = _reference_log_time(first_log_dt, run_started_at, ref_utc)

    # Next start line by step position, used only if an earlier step has no end marker.
    ordered_starts = sorted((line_no, jid) for jid, (line_no, _) in starts.items())
    next_start_after: Dict[str, int] = {}
    for pos, (_, jid) in enumerate(ordered_starts[:-1]):
        next_start_after[jid] = ordered_starts[pos + 1][0]

    steps: List[StepState] = []
    for idx, spec in enumerate(step_specs):
        job_id = spec.id
        title = getattr(spec, "title", job_id)
        description = getattr(spec, "description", "")
        if job_id in starts:
            start_line, start_dt = starts[job_id]
            is_last_started = job_id == last_started_id
            if job_id in ends:
                end_line, end_dt, outcome = ends[job_id]
                status = "SUCCEEDED" if outcome == "done" else "FAILED"
                icon, label, css = STATUS_LABELS[status]
                duration_s = max(0, int((end_dt - start_dt).total_seconds()))
                # Keep trailing traceback lines with the last started job when it failed.
                line_end: Optional[int] = None if (outcome == "failed" and is_last_started) else end_line + 1
            elif run_active and is_last_started:
                status = "RUNNING"
                icon, label, css = STATUS_LABELS[status]
                duration_s = max(0, int((ref_log_dt - start_dt).total_seconds())) if ref_log_dt is not None else 0
                line_end = None
            else:
                status = run_status if run_status in _ENDED_FALLBACK else "FAILED"
                icon, label, css = STATUS_LABELS[status]
                duration_s = (
                    max(0, int((ref_log_dt - start_dt).total_seconds()))
                    if (ref_log_dt is not None and not run_active)
                    else None
                )
                line_end = None if is_last_started else next_start_after.get(job_id)
            steps.append(StepState(
                number=idx + 1,
                id=job_id,
                title=title,
                description=description,
                status=status,
                icon=icon,
                label=label,
                css=css,
                started_at=start_dt,
                duration_s=duration_s,
                duration_text=format_duration_s(duration_s),
                line_start=start_line,
                line_end=line_end,
                started=True,
            ))
        else:
            if run_active and idx > last_started_idx:
                status = "WAITING"
                icon, label, css = NOT_STARTED
            else:
                status = "SKIPPED"
                icon, label, css = STATUS_LABELS["SKIPPED"]
            steps.append(StepState(
                number=idx + 1,
                id=job_id,
                title=title,
                description=description,
                status=status,
                icon=icon,
                label=label,
                css=css,
                started_at=None,
                duration_s=None,
                duration_text="—",
                line_start=None,
                line_end=None,
                started=False,
            ))

    return ParsedRunSteps(has_markers=has_markers, steps=steps)


def slice_log_lines(lines: Sequence[str], step: StepState) -> List[str]:
    """Return the lines belonging to one started step."""
    if not step.started or step.line_start is None:
        return []
    if step.line_end is None:
        return list(lines[step.line_start:])
    return list(lines[step.line_start:step.line_end])
