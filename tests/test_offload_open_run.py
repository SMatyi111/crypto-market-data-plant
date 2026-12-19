"""Open-run guard of the cold-tier offload.

Eligibility is judged from the run dir's start time, but a rotate_at_midnight lane's
run stays open for ~24-25 h. With min_age_days 1 the offloader copied a still-open
liquidation run, the writer then grew it, and every later pass ended in
cold_target_mismatch (2026-12-15). These tests pin: an open run younger than the
open-run bound is skipped (no cold copy, no index row, not a failure); it moves once
finalized; a never-finalized (crashed) run moves once past the bound; ordinary
finalized runs are unchanged.
"""

from __future__ import annotations

import json
import os
import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

from crypto_collector import cli
from crypto_collector import offload as offload_module
from crypto_collector.cli import _job_args, build_parser, run_archive_offload
from crypto_collector.offload import (
    DEFAULT_OPEN_RUN_MAX_HOURS,
    OFFLOAD_INDEX_FILENAME,
    SKIPPED_OPEN_RUN_ACTION,
    OffloadLaneSpec,
    offload_accounted_runs,
)
from crypto_collector.ops import JobSpec

LANE = "bybit_perp_liquidations_solusdt"


def _run_name(hours_ago: float) -> str:
    started = datetime.now(tz=UTC) - timedelta(hours=hours_ago)
    return started.strftime("%Y%m%d_%H%M%S")


def _make_open_run(raw_root: Path, hours_ago: float, *, lane: str = LANE) -> Path:
    """A run as the collector leaves it mid-segment: raw + clean, a replay summary
    from a scorer, and no metrics/summary.jsonl (a sparse lane never reaches the
    1000-frame progress row)."""
    run_dir = raw_root / lane / _run_name(hours_ago)
    (run_dir / "raw").mkdir(parents=True)
    (run_dir / "clean").mkdir(parents=True)
    (run_dir / "metrics").mkdir(parents=True)
    (run_dir / "raw" / "messages.jsonl").write_text('{"m":1}\n', encoding="utf-8")
    (run_dir / "clean" / "events.jsonl").write_text('{"e":1}\n', encoding="utf-8")
    (run_dir / "metrics" / "replay_summary.json").write_text(
        json.dumps({"replayable": True, "findings": [], "event_count": 1}), encoding="utf-8"
    )
    return run_dir


def _append_summary_row(run_dir: Path, *, partial: bool) -> None:
    path = run_dir / "metrics" / "summary.jsonl"
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps({"raw_messages": 1, "partial": partial}, sort_keys=True) + "\n")


def _finalize(run_dir: Path) -> None:
    """What the writer does after the 24 h mark: one more frame, then the final
    partial=false metrics row (the file count and bytes both grow)."""
    with (run_dir / "raw" / "messages.jsonl").open("a", encoding="utf-8") as handle:
        handle.write('{"m":2}\n')
    with (run_dir / "clean" / "events.jsonl").open("a", encoding="utf-8") as handle:
        handle.write('{"e":2}\n')
    _append_summary_row(run_dir, partial=False)


def _age_tree(run_dir: Path, seconds: float) -> None:
    """Backdate every file and dir mtime so the settle window has passed."""
    stamp = datetime.now(tz=UTC).timestamp() - seconds
    for path in [run_dir, *run_dir.rglob("*")]:
        os.utime(path, (stamp, stamp))


def _age_only_lane(lane: str = LANE) -> OffloadLaneSpec:
    return OffloadLaneSpec(source=lane, gate="age_only")


def _offload(raw_root: Path, cold_root: Path, **kwargs):
    kwargs.setdefault("lanes", [_age_only_lane()])
    kwargs.setdefault("min_age_days", 1.0)
    kwargs.setdefault("apply", True)
    return offload_accounted_runs(raw_root=raw_root, cold_root=cold_root, **kwargs)


def _index_rows(cold_root: Path) -> list[dict]:
    path = cold_root / OFFLOAD_INDEX_FILENAME
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


def test_open_run_past_min_age_is_skipped_and_nothing_is_written(tmp_path: Path) -> None:
    raw_root, cold_root = tmp_path / "raw", tmp_path / "cold"
    run_dir = _make_open_run(raw_root, hours_ago=24.1)
    _age_tree(run_dir, 3 * 3600)  # silent for hours: a quiet lane, still open

    report = _offload(raw_root, cold_root)

    assert report.status == "ok"
    assert report.failed_count == 0
    assert report.moved_count == 0
    assert report.eligible_count == 0
    assert report.scanned_run_count == 1
    assert report.skipped_open_run_count == 1
    assert report.lanes[0].skipped_open_run_count == 1
    assert [run.action for run in report.runs] == [SKIPPED_OPEN_RUN_ACTION]
    assert report.runs[0].error is None
    assert "skipped_open_runs:1" in report.findings
    assert run_dir.exists()
    assert not (cold_root / LANE).exists()
    assert _index_rows(cold_root) == []
    payload = report.to_dict()
    assert payload["skipped_open_run_count"] == 1
    assert payload["open_run_max_hours"] == DEFAULT_OPEN_RUN_MAX_HOURS


def test_open_run_moves_on_a_later_pass_after_finalization(tmp_path: Path) -> None:
    raw_root, cold_root = tmp_path / "raw", tmp_path / "cold"
    run_dir = _make_open_run(raw_root, hours_ago=24.1)
    assert _offload(raw_root, cold_root).skipped_open_run_count == 1

    _finalize(run_dir)
    _age_tree(run_dir, 20 * 60)
    report = _offload(raw_root, cold_root)

    assert report.status == "ok"
    assert report.moved_count == 1
    assert report.skipped_open_run_count == 0
    assert not run_dir.exists()
    cold_run = cold_root / LANE / run_dir.name
    assert (cold_run / "metrics" / "summary.jsonl").exists()
    assert (cold_run / "clean" / "events.jsonl").read_text(encoding="utf-8").count("\n") == 2
    rows = _index_rows(cold_root)
    assert len(rows) == 1 and rows[0]["file_count"] == 4


def test_progress_row_alone_does_not_mark_a_run_finished(tmp_path: Path) -> None:
    raw_root, cold_root = tmp_path / "raw", tmp_path / "cold"
    run_dir = _make_open_run(raw_root, hours_ago=24.5)
    _append_summary_row(run_dir, partial=False)
    _append_summary_row(run_dir, partial=True)  # last row wins: still in flight
    _age_tree(run_dir, 3600)

    report = _offload(raw_root, cold_root)

    assert report.skipped_open_run_count == 1
    assert run_dir.exists()


def test_torn_final_row_is_not_a_finalization_marker(tmp_path: Path) -> None:
    raw_root, cold_root = tmp_path / "raw", tmp_path / "cold"
    run_dir = _make_open_run(raw_root, hours_ago=24.5)
    (run_dir / "metrics" / "summary.jsonl").write_text('{"partial": fal', encoding="utf-8")
    _age_tree(run_dir, 3600)

    assert _offload(raw_root, cold_root).skipped_open_run_count == 1
    assert run_dir.exists()


def test_finalized_run_waits_for_the_settle_window(tmp_path: Path) -> None:
    # The post-segment replay summary lands just after the final metrics row.
    raw_root, cold_root = tmp_path / "raw", tmp_path / "cold"
    run_dir = _make_open_run(raw_root, hours_ago=24.5)
    _append_summary_row(run_dir, partial=False)  # written just now

    assert _offload(raw_root, cold_root).skipped_open_run_count == 1
    assert run_dir.exists()

    _age_tree(run_dir, 20 * 60)
    assert _offload(raw_root, cold_root).moved_count == 1
    assert not run_dir.exists()


def test_crashed_run_never_finalized_moves_once_past_the_bound(tmp_path: Path) -> None:
    raw_root, cold_root = tmp_path / "raw", tmp_path / "cold"
    run_dir = _make_open_run(raw_root, hours_ago=DEFAULT_OPEN_RUN_MAX_HOURS + 0.5)

    report = _offload(raw_root, cold_root)

    assert report.status == "ok"
    assert report.skipped_open_run_count == 0
    assert report.moved_count == 1
    assert not run_dir.exists()
    assert (cold_root / LANE / run_dir.name).exists()


def test_ordinary_finalized_segment_runs_move_as_before(tmp_path: Path) -> None:
    # A 30-minute segment lane: its runs finalized ~23.5 h before they turn 1 day old.
    lane = "binance_trades"
    raw_root, cold_root = tmp_path / "raw", tmp_path / "cold"
    promotion_index = tmp_path / "curated" / "_promotion_index.jsonl"
    promotion_index.parent.mkdir(parents=True)
    runs = []
    for hours_ago in (24.2, 25.0, 30.0):
        run_dir = _make_open_run(raw_root, hours_ago=hours_ago, lane=lane)
        _append_summary_row(run_dir, partial=True)
        _append_summary_row(run_dir, partial=False)
        _age_tree(run_dir, (hours_ago - 0.6) * 3600)
        runs.append(run_dir)
    with promotion_index.open("w", encoding="utf-8") as handle:
        for run_dir in runs:
            handle.write(json.dumps({"run_path": str(run_dir)}) + "\n")
    spec = OffloadLaneSpec(source=lane, promotion_index=promotion_index)

    report = _offload(raw_root, cold_root, lanes=[spec])

    assert report.status == "ok"
    assert report.moved_count == 3
    assert report.skipped_open_run_count == 0
    assert all(not run_dir.exists() for run_dir in runs)


def test_open_run_on_indexed_lane_is_not_counted_stuck(tmp_path: Path) -> None:
    lane = "binance_trades"
    raw_root, cold_root = tmp_path / "raw", tmp_path / "cold"
    run_dir = _make_open_run(raw_root, hours_ago=24.2, lane=lane)
    spec = OffloadLaneSpec(
        source=lane, promotion_index=tmp_path / "curated" / "_promotion_index.jsonl"
    )

    report = _offload(raw_root, cold_root, lanes=[spec])

    assert report.status == "ok"
    assert report.stuck_unaccounted_count == 0
    assert report.skipped_open_run_count == 1
    assert run_dir.exists()


def test_guard_is_inert_when_min_age_exceeds_the_bound(tmp_path: Path) -> None:
    # Lanes at min_age_days 4 (the pre-2026-12-10 setting) never meet the guard.
    raw_root, cold_root = tmp_path / "raw", tmp_path / "cold"
    run_dir = _make_open_run(raw_root, hours_ago=4 * 24 + 1)

    report = _offload(raw_root, cold_root, min_age_days=4.0)

    assert report.moved_count == 1
    assert report.skipped_open_run_count == 0
    assert not run_dir.exists()


def test_wedge_regression_copy_while_open_then_source_grows(tmp_path: Path, monkeypatch) -> None:
    """Reproduce the 2026-12-15 wedge on the old logic (guard disabled), then show the
    guard prevents it. On the live box the hot delete failed because the collector
    still held the files open; the test stands in for that with a failing rmtree on
    the hot run dir."""
    real_rmtree = shutil.rmtree

    def make_failing_rmtree(hot_root: Path):
        def failing_rmtree(path, *args, **kwargs):
            if Path(path).is_relative_to(hot_root):
                raise PermissionError("file in use by the collector")
            return real_rmtree(path, *args, **kwargs)

        return failing_rmtree

    # Old logic (open_run_max_hours=0): copy + index while open, delete fails,
    # the writer grows the run, and the next pass is a permanent mismatch.
    old_raw, old_cold = tmp_path / "old" / "raw", tmp_path / "old" / "cold"
    old_run = _make_open_run(old_raw, hours_ago=24.1)
    monkeypatch.setattr(offload_module.shutil, "rmtree", make_failing_rmtree(old_raw))
    first = _offload(old_raw, old_cold, open_run_max_hours=0)
    assert first.failed_count == 1
    assert len(_index_rows(old_cold)) == 1  # the index already claims the move
    monkeypatch.setattr(offload_module.shutil, "rmtree", real_rmtree)
    _finalize(old_run)
    _age_tree(old_run, 20 * 60)
    second = _offload(old_raw, old_cold, open_run_max_hours=0)
    assert second.status == "error"
    assert [run.action for run in second.runs] == ["cold_target_mismatch"]

    # With the guard: the first pass skips, so nothing reaches cold or the index,
    # and the finalized run moves whole on the next pass.
    new_raw, new_cold = tmp_path / "new" / "raw", tmp_path / "new" / "cold"
    new_run = _make_open_run(new_raw, hours_ago=24.1)
    monkeypatch.setattr(offload_module.shutil, "rmtree", make_failing_rmtree(new_raw))
    first = _offload(new_raw, new_cold)
    assert first.status == "ok"
    assert [run.action for run in first.runs] == [SKIPPED_OPEN_RUN_ACTION]
    assert not (new_cold / LANE).exists()
    assert _index_rows(new_cold) == []
    monkeypatch.setattr(offload_module.shutil, "rmtree", real_rmtree)
    _finalize(new_run)
    _age_tree(new_run, 20 * 60)
    second = _offload(new_raw, new_cold)
    assert second.status == "ok"
    assert second.moved_count == 1
    rows = _index_rows(new_cold)
    assert len(rows) == 1 and rows[0]["file_count"] == 4
    assert (new_cold / LANE / new_run.name / "metrics" / "summary.jsonl").exists()


def test_runner_job_succeeds_when_only_open_runs_are_left(tmp_path: Path) -> None:
    raw_root, cold_root = tmp_path / "raw", tmp_path / "cold"
    _make_open_run(raw_root, hours_ago=24.1)
    args = SimpleNamespace(
        raw_root=raw_root,
        cold_root=cold_root,
        lanes=[{"source": LANE, "gate": "age_only"}],
        min_age_days=1.0,
        limit=100,
        quarantine_unaccounted_after_days=None,
        quarantine_unaccounted_limit=0,
        apply=True,
        open_run_max_hours=DEFAULT_OPEN_RUN_MAX_HOURS,
        ops_root=tmp_path / "ops",
        write_report=False,
        format="json",
    )

    report = run_archive_offload(args)  # raises on failed moves; must not here

    assert report.status == "ok"
    assert report.skipped_open_run_count == 1


@pytest.mark.parametrize("bad", [-1.0, float("nan"), float("inf"), True, 1e11, "27"])
def test_open_run_max_hours_rejects_bad_values(tmp_path: Path, bad) -> None:
    with pytest.raises(ValueError, match="open_run_max_hours"):
        _offload(tmp_path / "raw", tmp_path / "cold", open_run_max_hours=bad)


def test_default_bound_covers_the_longest_legitimate_run() -> None:
    # A rotate_at_midnight subprocess is killed at this limit; the run dir is
    # created after the subprocess starts, so no run can stay open longer.
    assert DEFAULT_OPEN_RUN_MAX_HOURS * 3600 >= cli._MIDNIGHT_ROTATION_TIMEOUT_SECONDS + 3600


def test_job_args_thread_open_run_max_hours() -> None:
    base = {"cold_root": r"D:\cold", "lanes": []}
    default = _job_args(JobSpec(name="o", job_type="archive-offload", interval_seconds=3600, args=base))
    assert default.open_run_max_hours == DEFAULT_OPEN_RUN_MAX_HOURS
    custom = _job_args(
        JobSpec(
            name="o",
            job_type="archive-offload",
            interval_seconds=3600,
            args={**base, "open_run_max_hours": 30.0},
        )
    )
    assert custom.open_run_max_hours == 30.0
    # An explicit JSON null means "use the default"; it must not reach the
    # validator and fail every hourly pass.
    null = _job_args(
        JobSpec(
            name="o",
            job_type="archive-offload",
            interval_seconds=3600,
            args={**base, "open_run_max_hours": None},
        )
    )
    assert null.open_run_max_hours == DEFAULT_OPEN_RUN_MAX_HOURS


def test_cli_parses_open_run_max_hours() -> None:
    parser = build_parser()
    base = ["archive-offload", "--cold-root", "cold", "--lanes-file", "lanes.json"]
    assert parser.parse_args(base).open_run_max_hours == DEFAULT_OPEN_RUN_MAX_HOURS
    assert parser.parse_args([*base, "--open-run-max-hours", "0"]).open_run_max_hours == 0.0
