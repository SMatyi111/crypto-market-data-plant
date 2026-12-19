"""Cold-tier offload for raw run directories.

Moves *accounted-for* raw run dirs (promoted into curated parquet, or quarantined
with a diagnostics bundle) older than a retention window from the hot archive
(NVMe) to a cold archive on another disk, freeing the hot disk while keeping raw
forever. The hot raw tree stays bounded at ~retention-window days.

Safety model — a run dir is only ever deleted from the hot tier when BOTH hold:

* it appears in its lane's `_promotion_index.jsonl` (the promoter flushes parquet
  rows durably BEFORE writing the index entry, so an index hit implies the curated
  copy is on disk) OR in the lane's `_quarantine_index.jsonl` (known-bad, has a
  diagnostics bundle); and
* a byte-identical copy (per-file relative paths + sizes) exists in the cold tier.

Old run dirs in NEITHER index are never moved. They are surfaced as
`stuck_unaccounted_runs` findings unless the optional preserve-first backstop is
enabled; after at least the full offload-age window, that path writes bounded
diagnostics and a quarantine index row before the normal verified move can act.
This prevents silent aging into deletion while giving interrupted runs a safe,
observable terminal state.

A run that may still be open (younger than `open_run_max_hours` and without its
final metrics row, or changed in the last few minutes) is never copied: it is
reported as `skipped_open_run` and retried on a later pass.
"""

from __future__ import annotations

import json
import shutil
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from math import isfinite
from pathlib import Path
from typing import Any

from .storage import JsonlSink, write_text_atomic
from .quarantine import quarantine_aged_unaccounted_run

# Cap how many stuck (old-but-unaccounted) run paths are listed per lane in the
# report. The COUNT is always exact; this only bounds the example paths so a
# stalled lane with thousands of unscored runs doesn't balloon the job log.
_STUCK_EXAMPLE_CAP = 5

# Staging directory inside each cold lane dir. A copy lands here first and is
# renamed into place only after it verifies, so a crash mid-copy can never leave
# a half-written run dir that looks final.
_PARTIAL_DIRNAME = ".offload_partial"

OFFLOAD_INDEX_FILENAME = "_offload_index.jsonl"

# Open-run guard. Eligibility is judged from the run dir's START time, but a
# day-bounded (rotate_at_midnight) lane's run stays open for ~24-25 h, and a sparse
# lane only notices its midnight deadline on the next frame. With min_age_days 1
# the offloader copied two still-open liquidation runs (2026-12-13, 2026-12-15);
# the second grew after the copy and wedged in cold_target_mismatch. A run younger
# than this bound is moved only once it carries its finalization marker. Past the
# bound it moves as before, so a crashed run that never finalized cannot strand.
# Default = the longest legitimate run the runner allows (a rotate_at_midnight
# subprocess is killed at cli._MIDNIGHT_ROTATION_TIMEOUT_SECONDS = 90,000 s = 25 h,
# and the run dir is created after the subprocess starts) plus a 2 h margin.
# tests/test_offload.py pins the two constants together.
DEFAULT_OPEN_RUN_MAX_HOURS = 27.0
# Upper limit for a configured bound (10 years): far above any sane value, and it
# keeps timedelta() from overflowing on a typo instead of raising a clear error.
_OPEN_RUN_MAX_HOURS_CEILING = 87_600.0

# A finalized run may still receive its post-segment files for a short while
# (the collector writes the final metrics row, closes its sinks, then replays the
# run into metrics/replay_summary.json). Treat a finalized run as closed only once
# nothing in it has changed for this long.
_CLOSED_RUN_SETTLE_SECONDS = 600.0

SKIPPED_OPEN_RUN_ACTION = "skipped_open_run"

# Latest offload report, persisted to the ops root after every execution so the
# health surface can read offload state. The report object itself used to be
# discarded after a one-line job log entry, which hid a 14k-run stuck cohort
# behind "all jobs success" for a week (2026-07-04 audit).
OFFLOAD_REPORT_FILENAME = "offload_report_latest.json"


@dataclass(slots=True)
class OffloadLaneSpec:
    """One raw lane eligible for offload.

    Index paths are explicit (not derived from the lane name) on purpose: lane-name
    convention drift has already produced one real bug in the offline scorer's venue
    derivation, and the promote jobs in the same ops config carry these exact paths
    anyway, so the config is the single source of truth.

    gate="indexed" (default) offloads only promoted/quarantined runs and flags the
    rest as stuck — for lanes whose curation runs as separate score/promote jobs.
    gate="age_only" offloads every sufficiently old run — for lanes with no per-run
    promotion index because curation happens at write time (kalshi normalizes inline)
    or the lane is dead (delisted venue) and nothing will ever promote it. Offload
    verifies the cold copy before deleting either way, so age_only relocates data,
    it cannot lose it.

    min_age_days overrides the job-level age for this lane only (e.g. the Kalshi
    quote lane rotates to cold after 3 days because its curation is inline and
    nothing downstream needs the raw hot). A per-lane override keeps a single job
    owning the whole raw_root — a second job over the same root would warn
    `unconfigured_lane` for every dir it doesn't own, forever.
    """

    source: str
    promotion_index: Path | None = None
    quarantine_index: Path | None = None
    gate: str = "indexed"
    min_age_days: float | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> OffloadLaneSpec:
        source = str(raw.get("source") or "").strip()
        gate = str(raw.get("gate") or "indexed")
        if gate not in ("indexed", "age_only"):
            raise ValueError(f"offload lane gate must be 'indexed' or 'age_only': {raw!r}")
        promotion_index = raw.get("promotion_index")
        if not source or (gate == "indexed" and not promotion_index):
            raise ValueError(
                f"offload lane needs 'source' (and 'promotion_index' unless gate=age_only): {raw!r}"
            )
        raw_age = raw.get("min_age_days")
        min_age_days: float | None = None
        if raw_age is not None:
            if (
                isinstance(raw_age, bool)
                or not isinstance(raw_age, (int, float))
                or not isfinite(raw_age)
                or raw_age <= 0
            ):
                raise ValueError(
                    f"offload lane min_age_days must be a positive number: {raw!r}"
                )
            min_age_days = float(raw_age)
        quarantine_index = raw.get("quarantine_index")
        return cls(
            source=source,
            promotion_index=Path(promotion_index) if promotion_index else None,
            quarantine_index=Path(quarantine_index) if quarantine_index else None,
            gate=gate,
            min_age_days=min_age_days,
        )


@dataclass(slots=True)
class OffloadRunStatus:
    run_path: str
    lane: str
    action: str
    cold_path: str | None = None
    bytes: int = 0
    file_count: int = 0
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(slots=True)
class OffloadLaneStatus:
    source: str
    min_age_days: float | None = None  # effective age for this lane (override or job default)
    scanned_count: int = 0
    eligible_count: int = 0
    moved_count: int = 0
    backstop_candidate_count: int = 0
    backstopped_count: int = 0
    stuck_unaccounted_count: int = 0
    stuck_examples: list[str] = field(default_factory=list)
    skipped_open_run_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(slots=True)
class OffloadReport:
    status: str
    mode: str
    checked_at: str
    raw_root: str
    cold_root: str
    min_age_days: float
    scanned_run_count: int
    eligible_count: int
    moved_count: int
    moved_bytes: int
    failed_count: int
    backstop_candidate_count: int
    backstopped_count: int
    backstop_failed_count: int
    stuck_unaccounted_count: int
    findings: list[str]
    lanes: list[OffloadLaneStatus]
    runs: list[OffloadRunStatus]
    # Past min_age but possibly still being written (see DEFAULT_OPEN_RUN_MAX_HOURS).
    # Not a failure: these move on a later pass once finalized or past the bound.
    skipped_open_run_count: int = 0
    open_run_max_hours: float = DEFAULT_OPEN_RUN_MAX_HOURS

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "mode": self.mode,
            "checked_at": self.checked_at,
            "raw_root": self.raw_root,
            "cold_root": self.cold_root,
            "min_age_days": self.min_age_days,
            "scanned_run_count": self.scanned_run_count,
            "eligible_count": self.eligible_count,
            "moved_count": self.moved_count,
            "moved_bytes": self.moved_bytes,
            "failed_count": self.failed_count,
            "backstop_candidate_count": self.backstop_candidate_count,
            "backstopped_count": self.backstopped_count,
            "backstop_failed_count": self.backstop_failed_count,
            "stuck_unaccounted_count": self.stuck_unaccounted_count,
            "skipped_open_run_count": self.skipped_open_run_count,
            "open_run_max_hours": self.open_run_max_hours,
            "findings": self.findings,
            "lanes": [lane.to_dict() for lane in self.lanes],
            "runs": [run.to_dict() for run in self.runs],
        }


def write_offload_report_latest(report: OffloadReport, ops_root: Path) -> Path:
    """Atomically persist ``report`` as ``<ops_root>/offload_report_latest.json``.

    The health check may read this file at any moment, so a torn or half-written
    JSON must be impossible. No fsync: losing the write to a power cut just means
    the next hourly run rewrites it.
    """
    path = ops_root / OFFLOAD_REPORT_FILENAME
    write_text_atomic(path, json.dumps(report.to_dict(), indent=2, sort_keys=True))
    return path


def offload_accounted_runs(
    *,
    raw_root: Path,
    cold_root: Path,
    lanes: list[OffloadLaneSpec],
    min_age_days: float = 14.0,
    limit: int = 200,
    quarantine_unaccounted_after_days: float | None = None,
    quarantine_unaccounted_limit: int = 0,
    apply: bool = False,
    open_run_max_hours: float = DEFAULT_OPEN_RUN_MAX_HOURS,
) -> OffloadReport:
    checked_at = datetime.now(tz=UTC)

    if (
        isinstance(open_run_max_hours, bool)
        or not isinstance(open_run_max_hours, (int, float))
        or not isfinite(open_run_max_hours)
        or open_run_max_hours < 0
        or open_run_max_hours > _OPEN_RUN_MAX_HOURS_CEILING
    ):
        raise ValueError(
            "open_run_max_hours must be a number between 0 (guard off) and "
            f"{_OPEN_RUN_MAX_HOURS_CEILING:.0f}"
        )
    # Runs that started before this instant are past the longest legitimate run
    # and are treated as closed whatever their markers say (crashed runs included).
    open_run_cutoff = checked_at - timedelta(hours=float(open_run_max_hours))

    if quarantine_unaccounted_after_days is not None:
        if (
            isinstance(quarantine_unaccounted_after_days, bool)
            or not isfinite(quarantine_unaccounted_after_days)
            or quarantine_unaccounted_after_days <= 0
        ):
            raise ValueError("quarantine_unaccounted_after_days must be a positive number")
    if quarantine_unaccounted_limit < 0:
        raise ValueError("quarantine_unaccounted_limit must be non-negative")

    # Validate the entire mutation plan before touching the first lane. A bad
    # override on a later lane must not leave earlier lanes half-backstopped.
    if quarantine_unaccounted_after_days is not None:
        for lane in lanes:
            if lane.gate != "indexed":
                continue
            lane_age_days = lane.min_age_days if lane.min_age_days is not None else min_age_days
            if quarantine_unaccounted_after_days < lane_age_days:
                raise ValueError(
                    "quarantine_unaccounted_after_days must be at least the effective "
                    f"offload age for lane {lane.source!r} ({lane_age_days} days)"
                )
            if apply and quarantine_unaccounted_limit > 0 and lane.quarantine_index is None:
                raise ValueError(
                    f"indexed lane {lane.source!r} needs quarantine_index when the "
                    "unaccounted backstop is enabled in apply mode"
                )

    findings: list[str] = []
    lane_statuses: list[OffloadLaneStatus] = []
    runs: list[OffloadRunStatus] = []
    scanned_run_count = 0
    eligible_count = 0
    moved_count = 0
    moved_bytes = 0
    failed_count = 0
    backstop_candidate_count = 0
    backstopped_count = 0
    backstop_failed_count = 0
    stuck_total = 0
    skipped_open_run_count = 0
    budget = max(0, int(limit))
    backstop_budget = int(quarantine_unaccounted_limit)

    # A lane that exists on disk but is absent from the config would silently hoard
    # the hot disk forever (the same shape as the collector-concurrency starvation
    # trap: config grows, companion setting doesn't). Surface it loudly.
    configured = {lane.source for lane in lanes}
    if raw_root.exists():
        for child in sorted(raw_root.iterdir()):
            if not child.is_dir() or child.name.startswith("_"):
                continue
            if child.name not in configured:
                findings.append(f"unconfigured_lane:{child.name}")

    index_cache: dict[str, set[str]] = {}
    index_sink: JsonlSink | None = None

    for lane in lanes:
        lane_age_days = lane.min_age_days if lane.min_age_days is not None else min_age_days
        lane_cutoff = checked_at - timedelta(days=lane_age_days)
        backstop_cutoff = (
            checked_at - timedelta(days=quarantine_unaccounted_after_days)
            if quarantine_unaccounted_after_days is not None
            else None
        )
        lane_status = OffloadLaneStatus(source=lane.source, min_age_days=lane_age_days)
        lane_statuses.append(lane_status)
        lane_raw = raw_root / lane.source
        if not lane_raw.exists():
            findings.append(f"missing_lane_dir:{lane.source}")
            continue

        accounted: set[str] | None = None
        if lane.gate == "indexed":
            # No promotion index on an indexed lane means nothing can be proven
            # promoted => every old run reports stuck rather than anything moving.
            accounted = set()
            if lane.promotion_index is not None:
                accounted |= _load_index_run_paths(lane.promotion_index, index_cache)
            if lane.quarantine_index is not None:
                accounted |= _load_index_run_paths(lane.quarantine_index, index_cache)

        # Oldest first so a backlog drains deterministically from the far end.
        for run_dir in sorted(path for path in lane_raw.iterdir() if path.is_dir()):
            started_at = _parse_run_started_at(run_dir)
            if started_at is None or started_at >= lane_cutoff:
                continue
            scanned_run_count += 1
            lane_status.scanned_count += 1
            run_key = str(run_dir)

            # Before the accounting gate: an open run is neither stuck nor a
            # backstop candidate, and it must never be copied (a copy that the
            # writer then outgrows wedges in cold_target_mismatch for good).
            if started_at >= open_run_cutoff and _run_may_be_open(run_dir, checked_at):
                skipped_open_run_count += 1
                lane_status.skipped_open_run_count += 1
                runs.append(
                    OffloadRunStatus(
                        run_path=run_key,
                        lane=lane.source,
                        action=SKIPPED_OPEN_RUN_ACTION,
                    )
                )
                continue

            if accounted is not None and run_key not in accounted:
                is_backstop_candidate = (
                    backstop_cutoff is not None and started_at < backstop_cutoff
                )
                if is_backstop_candidate:
                    backstop_candidate_count += 1
                    lane_status.backstop_candidate_count += 1
                    if apply and backstop_budget > 0:
                        assert lane.quarantine_index is not None  # validated before mutation
                        backstop_budget -= 1
                        backstop = quarantine_aged_unaccounted_run(
                            run_dir,
                            quarantine_index_path=lane.quarantine_index,
                            checked_at=checked_at,
                        )
                        runs.append(
                            OffloadRunStatus(
                                run_path=run_key,
                                lane=lane.source,
                                action=backstop.action,
                                error=backstop.error,
                            )
                        )
                        if backstop.error is None:
                            accounted.add(run_key)
                            backstopped_count += 1
                            lane_status.backstopped_count += 1
                        else:
                            backstop_failed_count += 1

                if run_key not in accounted:
                    stuck_total += 1
                    lane_status.stuck_unaccounted_count += 1
                    if len(lane_status.stuck_examples) < _STUCK_EXAMPLE_CAP:
                        lane_status.stuck_examples.append(run_key)
                    continue

            if budget <= 0:
                continue
            budget -= 1
            eligible_count += 1
            lane_status.eligible_count += 1

            if not apply:
                size, count = _measure_dir(run_dir)
                runs.append(
                    OffloadRunStatus(
                        run_path=run_key,
                        lane=lane.source,
                        action="would_move",
                        cold_path=str(cold_root / lane.source / run_dir.name),
                        bytes=size,
                        file_count=count,
                    )
                )
                continue

            if index_sink is None:
                cold_root.mkdir(parents=True, exist_ok=True)
                index_sink = JsonlSink(cold_root, OFFLOAD_INDEX_FILENAME)
            status = _move_run_dir(
                run_dir=run_dir,
                lane=lane.source,
                cold_lane_root=cold_root / lane.source,
                index_sink=index_sink,
                checked_at=checked_at,
            )
            runs.append(status)
            if status.error is not None:
                failed_count += 1
            else:
                moved_count += 1
                moved_bytes += status.bytes
                lane_status.moved_count += 1

    if stuck_total:
        findings.append(f"stuck_unaccounted_runs:{stuck_total}")
    if skipped_open_run_count:
        # Informational only: it does not change the status (not a failure).
        findings.append(f"skipped_open_runs:{skipped_open_run_count}")
    if backstop_failed_count:
        findings.append(f"unaccounted_backstop_failures:{backstop_failed_count}")
    if eligible_count == 0:
        findings.append("no_offload_candidates")

    status = "ok"
    if any(finding.startswith(("stuck_unaccounted_runs", "unconfigured_lane", "missing_lane_dir")) for finding in findings):
        status = "warn"
    if failed_count:
        status = "error"
    if backstop_failed_count:
        status = "error"

    return OffloadReport(
        status=status,
        mode="apply" if apply else "dry-run",
        checked_at=checked_at.isoformat(),
        raw_root=str(raw_root),
        cold_root=str(cold_root),
        min_age_days=min_age_days,
        scanned_run_count=scanned_run_count,
        eligible_count=eligible_count,
        moved_count=moved_count,
        moved_bytes=moved_bytes,
        failed_count=failed_count,
        backstop_candidate_count=backstop_candidate_count,
        backstopped_count=backstopped_count,
        backstop_failed_count=backstop_failed_count,
        stuck_unaccounted_count=stuck_total,
        findings=findings,
        lanes=lane_statuses,
        runs=runs,
        skipped_open_run_count=skipped_open_run_count,
        open_run_max_hours=float(open_run_max_hours),
    )


def _move_run_dir(
    *,
    run_dir: Path,
    lane: str,
    cold_lane_root: Path,
    index_sink: JsonlSink,
    checked_at: datetime,
) -> OffloadRunStatus:
    run_key = str(run_dir)
    final_target = cold_lane_root / run_dir.name
    try:
        source_manifest = _file_manifest(run_dir)

        if final_target.exists():
            # Resume: a previous cycle copied (and possibly indexed) this run but died
            # before deleting the source. Re-verify against the source before deleting —
            # a name collision with different content must never cost the hot copy.
            cold_manifest = _file_manifest(final_target)
            if cold_manifest != source_manifest:
                # A crash mid-rmtree leaves a partially-deleted source: every
                # remaining source file still matches the verified cold copy, the
                # source is just a strict subset. That's a resumable partial delete
                # — finish it. Anything else (extra or size-changed source files)
                # is a genuine collision and the hot copy is kept. Without the
                # subset check, one interrupted delete wedged the run in a
                # permanent cold_target_mismatch that errored every later pass.
                # (vacuously true for an empty leftover dir skeleton — rmtree got
                # them all; index-before-delete means its row was already written)
                is_partial_delete = all(
                    cold_manifest.get(name) == size
                    for name, size in source_manifest.items()
                )
                if not is_partial_delete:
                    return OffloadRunStatus(
                        run_path=run_key,
                        lane=lane,
                        action="cold_target_mismatch",
                        cold_path=str(final_target),
                        error="cold target exists with different content; source kept",
                    )
            # Index BEFORE deleting, mirroring the fresh-move ordering. A previous
            # cycle that died between its rename and its index write left the run
            # cold-only with NO index row — breaking the "raw remains locatable
            # after offload" contract (STANDARDS §7). A duplicate row in the
            # append-only index (prior crash was after the write) is harmless;
            # a missing one is not.
            size = sum(cold_manifest.values())
            index_sink.write(
                {
                    "run_path": run_key,
                    "cold_path": str(final_target),
                    "lane": lane,
                    "moved_at": checked_at.isoformat(),
                    "bytes": size,
                    "file_count": len(cold_manifest),
                    "resumed": True,
                }
            )
            shutil.rmtree(run_dir)
            return OffloadRunStatus(
                run_path=run_key,
                lane=lane,
                action="resumed_delete",
                cold_path=str(final_target),
                bytes=size,
                file_count=len(cold_manifest),
            )

        partial_target = cold_lane_root / _PARTIAL_DIRNAME / run_dir.name
        if partial_target.exists():
            shutil.rmtree(partial_target)  # stale half-copy from a crashed cycle
        partial_target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copytree(run_dir, partial_target)

        if _file_manifest(partial_target) != source_manifest:
            shutil.rmtree(partial_target)
            return OffloadRunStatus(
                run_path=run_key,
                lane=lane,
                action="copy_verify_failed",
                cold_path=str(partial_target),
                error="copied tree did not match source; source kept",
            )

        partial_target.rename(final_target)
        size = sum(source_manifest.values())
        # Defense-in-depth re-verify BEFORE the index write and the destructive
        # step: a writer appending to the source AFTER the copy completed (a zombie
        # worker writing into an aged segment) would otherwise lose the appended
        # tail silently — and indexing first would record a move that didn't
        # complete, wedging the run in cold_target_mismatch on every later pass.
        # On abort the just-renamed cold copy is removed too (nothing references
        # it: no index row, source kept), so the next pass re-copies the grown
        # source cleanly. One stat pass per moved run.
        if _file_manifest(run_dir) != source_manifest:
            shutil.rmtree(final_target, ignore_errors=True)
            return OffloadRunStatus(
                run_path=run_key,
                lane=lane,
                action="source_changed_during_move",
                cold_path=str(final_target),
                error="source changed between copy and delete; source kept",
            )
        # Index BEFORE deleting the source: an index entry must imply the cold copy is
        # in place, and a crash between index and delete resumes safely above.
        index_sink.write(
            {
                "run_path": run_key,
                "cold_path": str(final_target),
                "lane": lane,
                "moved_at": checked_at.isoformat(),
                "bytes": size,
                "file_count": len(source_manifest),
            }
        )
        shutil.rmtree(run_dir)
        return OffloadRunStatus(
            run_path=run_key,
            lane=lane,
            action="moved",
            cold_path=str(final_target),
            bytes=size,
            file_count=len(source_manifest),
        )
    except Exception as exc:  # noqa: BLE001
        return OffloadRunStatus(
            run_path=run_key,
            lane=lane,
            action="failed",
            cold_path=str(final_target),
            error=str(exc),
        )


def _file_manifest(root: Path) -> dict[str, int]:
    """Relative path -> size for every file under root. Size+path equality is the
    verification bar: cheap enough to run on every move, and a truncated or missing
    file (the realistic copy-failure modes) always changes it."""
    manifest: dict[str, int] = {}
    for path in root.rglob("*"):
        if path.is_file():
            manifest[path.relative_to(root).as_posix()] = path.stat().st_size
    return manifest


def _measure_dir(root: Path) -> tuple[int, int]:
    manifest = _file_manifest(root)
    return sum(manifest.values()), len(manifest)


def _load_index_run_paths(path: Path, cache: dict[str, set[str]]) -> set[str]:
    key = str(path)
    if key in cache:
        return cache[key]
    run_paths: set[str] = set()
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            run_path = row.get("run_path")
            if run_path:
                run_paths.add(str(run_path))
    cache[key] = run_paths
    return run_paths


def _run_may_be_open(run_dir: Path, checked_at: datetime) -> bool:
    """True unless the run carries its finalization marker AND has been quiet for
    _CLOSED_RUN_SETTLE_SECONDS. Only called for runs younger than the open-run bound.

    The marker is the run's metrics/summary.jsonl ending in a row that is not a
    progress row. CollectorPipeline appends `partial: true` progress rows every
    `metrics_flush_every` frames (a sparse lane may write none for a whole day) and
    writes the final `partial: false` row in its shutdown path; the wallet-flow
    and backfill writers append one summary row only when the run is done. So an
    open run has no summary.jsonl or ends in a `partial: true` row; a hard-killed
    run looks the same and is released by the age bound instead. File mtimes alone
    cannot tell an open sparse run from a closed one (no frame for hours is normal
    on a liquidation lane), so a quiet period is required only in addition to the
    marker, to let the post-segment replay summary land before the copy.
    """
    if not _has_final_summary_row(run_dir / "metrics" / "summary.jsonl"):
        return True
    newest_mtime = _newest_mtime(run_dir)
    if newest_mtime is None:
        return False
    return checked_at.timestamp() - newest_mtime < _CLOSED_RUN_SETTLE_SECONDS


def _has_final_summary_row(path: Path) -> bool:
    try:
        with path.open("rb") as handle:
            handle.seek(0, 2)
            size = handle.tell()
            # Rows are small (a few hundred bytes); the tail holds the last one.
            handle.seek(max(0, size - 65536))
            tail = handle.read()
    except OSError:
        return False
    if not tail.endswith(b"\n"):
        # Empty file, or a torn last line from a killed writer: not finalized.
        return False
    lines = [line for line in tail.splitlines() if line.strip()]
    if not lines:
        return False
    try:
        row = json.loads(lines[-1])
    except (json.JSONDecodeError, UnicodeDecodeError):
        return False
    return isinstance(row, dict) and row.get("partial") is not True


def _newest_mtime(root: Path) -> float | None:
    newest: float | None = None
    for path in root.rglob("*"):
        try:
            mtime = path.stat().st_mtime
        except OSError:
            continue
        if newest is None or mtime > newest:
            newest = mtime
    return newest


def _parse_run_started_at(path: Path) -> datetime | None:
    try:
        return datetime.strptime(path.name, "%Y%m%d_%H%M%S").replace(tzinfo=UTC)
    except ValueError:
        return None
