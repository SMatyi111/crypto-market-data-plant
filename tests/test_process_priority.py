from __future__ import annotations

import ast
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from crypto_collector import cli, process_priority

REPO_ROOT = Path(__file__).resolve().parents[1]
windows_only = pytest.mark.skipif(sys.platform != "win32", reason="Windows process priorities")

# Starts with low CPU and disk priority (as Task Scheduler's default does), raises itself, then starts a worker.
CHILD = """
import subprocess, sys
from crypto_collector import process_priority as pp
pp._set_disk_priority(1)
before = pp.read_priority()
line = pp.raise_to_normal()
worker = subprocess.run(
    [sys.executable, "-c", "from crypto_collector.process_priority import read_priority; print(read_priority())"],
    capture_output=True, text=True, check=True).stdout.strip()
print(repr((before, pp.read_priority(), worker, line)))
"""


@windows_only
def test_low_priority_start_is_raised_and_inherited_by_workers() -> None:
    out = subprocess.run(
        [sys.executable, "-c", CHILD], capture_output=True, text=True, check=True,
        creationflags=subprocess.BELOW_NORMAL_PRIORITY_CLASS)
    before, after, worker, line = ast.literal_eval(out.stdout.strip())
    assert before == (process_priority.BELOW_NORMAL_PRIORITY_CLASS, 1)
    assert after == (process_priority.NORMAL_PRIORITY_CLASS, process_priority.IO_PRIORITY_NORMAL)
    assert ast.literal_eval(worker) == after
    assert line == "process priority: cpu class 0x4000 -> 0x20, disk 1 -> 2 (2 = normal)"


@windows_only
def test_higher_cpu_class_is_not_lowered() -> None:
    # Set inside the child: a venv's python.exe is a launcher, and Windows passes only lowered classes on to children.
    code = ("from crypto_collector import process_priority as pp; pp._set_cpu_class(0x8000); "
            "pp.raise_to_normal(); print(pp.read_priority()[0])")
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert int(out.stdout) == subprocess.ABOVE_NORMAL_PRIORITY_CLASS


def test_refusal_by_windows_does_not_stop_the_runner(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse() -> tuple[int, int]:
        raise OSError("access denied")

    monkeypatch.setattr(process_priority.sys, "platform", "win32")
    monkeypatch.setattr(process_priority, "read_priority", refuse)
    assert process_priority.raise_to_normal() == "process priority: NOT raised (access denied)"


def test_other_systems_are_left_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(process_priority.sys, "platform", "linux")
    assert "not changed" in process_priority.raise_to_normal()


def test_runner_raises_priority_before_it_starts_workers(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    order: list[str] = []

    class FakeRunner:
        def __init__(self, *args: object, **kwargs: object) -> None:
            order.append("runner")

        def run(self, *args: object, **kwargs: object) -> int:
            order.append("run")
            return 0

    monkeypatch.setattr(cli, "raise_to_normal", lambda: order.append("priority") or "process priority: test")
    monkeypatch.setattr(cli, "load_ops_config", lambda path: [object()])
    monkeypatch.setattr(cli, "OpsRunner", FakeRunner)
    cli.run_ops_runner(SimpleNamespace(
        config=tmp_path / "ops.json", ops_root=tmp_path, poll_seconds=1.0, max_runs=1, stop_on_error=False))
    assert order == ["priority", "runner", "run"]


def test_installer_does_not_use_the_low_default_priority() -> None:
    body = (REPO_ROOT / "scripts" / "install_startup_task.ps1").read_text(encoding="ascii")
    assert "-Priority 5 `" in body
