"""Keep the plant ahead of other programs' bulk disk reads (Windows only).

Task Scheduler starts a task at priority 7 unless told otherwise. That means the CPU class
BELOW_NORMAL and LOW disk priority, and every child process inherits both. While normal-priority
requests keep a drive busy, Windows lets low-priority ones through only slowly (test on this PC:
about 30 reads a second for a low reader, 5,600 for a normal one), so one bulk read at normal
priority on the archive drive can hold back every lane at once. That is the likely cause (about
90 %) of 2026-12-25 10:55Z, when the collectors stood still for 344 of 391 seconds with a healthy
drive and the CPU at 26-38 %. The runner therefore raises itself to normal CPU and disk priority at
start; its workers inherit both. Memory priority stays low (2 of 5). It only ever raises, never
lowers, and a failure must not stop the runner.
"""

from __future__ import annotations

import ctypes
import sys

IDLE_PRIORITY_CLASS = 0x40
BELOW_NORMAL_PRIORITY_CLASS = 0x4000
NORMAL_PRIORITY_CLASS = 0x20
LOW_CPU_CLASSES = (IDLE_PRIORITY_CLASS, BELOW_NORMAL_PRIORITY_CLASS)
PROCESS_IO_PRIORITY = 33  # PROCESSINFOCLASS.ProcessIoPriority
IO_PRIORITY_NORMAL = 2  # 0 very low, 1 low, 2 normal


def _apis() -> tuple[ctypes.CDLL, ctypes.CDLL, ctypes.c_void_p]:
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)  # type: ignore[attr-defined]
    ntdll = ctypes.WinDLL("ntdll")  # type: ignore[attr-defined]
    kernel32.GetCurrentProcess.restype = ctypes.c_void_p
    kernel32.GetPriorityClass.argtypes = [ctypes.c_void_p]
    kernel32.GetPriorityClass.restype = ctypes.c_uint32
    kernel32.SetPriorityClass.argtypes = [ctypes.c_void_p, ctypes.c_uint32]
    kernel32.SetPriorityClass.restype = ctypes.c_int
    ntdll.NtQueryInformationProcess.argtypes = [
        ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p, ctypes.c_uint32, ctypes.c_void_p]
    ntdll.NtQueryInformationProcess.restype = ctypes.c_int32
    ntdll.NtSetInformationProcess.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p, ctypes.c_uint32]
    ntdll.NtSetInformationProcess.restype = ctypes.c_int32
    return kernel32, ntdll, ctypes.c_void_p(kernel32.GetCurrentProcess())


def read_priority() -> tuple[int, int]:
    """(CPU priority class, disk priority) of this process. Windows only."""
    kernel32, ntdll, handle = _apis()
    cpu = kernel32.GetPriorityClass(handle)
    if not cpu:
        raise OSError(ctypes.get_last_error(), "GetPriorityClass failed")  # type: ignore[attr-defined]
    disk = ctypes.c_uint32()
    status = ntdll.NtQueryInformationProcess(handle, PROCESS_IO_PRIORITY, ctypes.byref(disk), ctypes.sizeof(disk), None)
    if status:
        raise OSError(f"NtQueryInformationProcess failed: 0x{status & 0xFFFFFFFF:08x}")
    return int(cpu), int(disk.value)


def _set_cpu_class(value: int) -> None:
    kernel32, _, handle = _apis()
    if not kernel32.SetPriorityClass(handle, value):
        raise OSError(ctypes.get_last_error(), "SetPriorityClass failed")  # type: ignore[attr-defined]


def _set_disk_priority(value: int) -> None:
    _, ntdll, handle = _apis()
    disk = ctypes.c_uint32(value)
    status = ntdll.NtSetInformationProcess(handle, PROCESS_IO_PRIORITY, ctypes.byref(disk), ctypes.sizeof(disk))
    if status:
        raise OSError(f"NtSetInformationProcess failed: 0x{status & 0xFFFFFFFF:08x}")


def raise_to_normal() -> str:
    """Raise this process to normal CPU and disk priority if it is below; return one line for the log."""
    if sys.platform != "win32":
        return "process priority: not changed (not Windows)"
    refused: list[str] = []
    try:
        before = read_priority()
        # Disk first, each step on its own: the disk priority is what ends the freezes, so a refused
        # CPU class must not keep it from being raised.
        for low, step, value in (
            (before[1] < IO_PRIORITY_NORMAL, _set_disk_priority, IO_PRIORITY_NORMAL),
            (before[0] in LOW_CPU_CLASSES, _set_cpu_class, NORMAL_PRIORITY_CLASS),
        ):
            if low:
                try:
                    step(value)
                except OSError as exc:
                    refused.append(str(exc))
        after = read_priority()
    except Exception as exc:  # the runner must start even if Windows refuses
        return f"process priority: NOT raised ({exc})"
    line = f"process priority: cpu class 0x{before[0]:x} -> 0x{after[0]:x}, disk {before[1]} -> {after[1]} (2 = normal)"
    if after[1] < IO_PRIORITY_NORMAL or after[0] in LOW_CPU_CLASSES:  # a job limit refuses without an error
        line += " STILL LOW"
    return f"{line} ({'; '.join(refused)})" if refused else line
