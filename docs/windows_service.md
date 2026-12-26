# Windows Startup Operation

This repo uses Windows Task Scheduler, not a custom Windows service.

> **Live data root: `G:\market_archive` (NVMe), since 2026-06-08.** Collection was cut
> over from `D:\market_archive` because the D: disk couldn't keep up with concurrent
> collection — the high-volume trade lanes backlogged past the 60s freshness gate and
> quarantined valid (merely-late) trades. `D:\market_archive` is retained **read-only as
> historical data** pending a separate backfill/merge (see `FOLLOW_UPS.md`). All paths
> below use G:; point `--ops-root` at `G:\market_archive\ops`.

## Install

Run from an elevated PowerShell:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\install_startup_task.ps1
```

This registers task `CryptoMarketDataPlant` with an `-AtStartup` trigger, running
as `SYSTEM` at highest privilege, and invokes:

```powershell
scripts\run_ops_runner.ps1
```

The runner selects `ops.live.local.json` if present, otherwise `ops.live.example.json`.

The task is installed with no execution time limit. This matters because Windows
Task Scheduler's default limit is 72 hours; a continuous data plant can otherwise
be stopped by Windows after three days even though the runner is healthy. The
installer replaces the whole task (`-Force`): read the warning under Priority
before you re-run it on the live PC.

### Priority

The installer sets `-Priority 4` (normal CPU, disk and memory priority). Task Scheduler's
default, 7, starts the plant with LOW disk priority. While normal-priority requests keep a
drive busy, Windows lets low ones through only slowly (test on this PC: about 30 reads a
second for a low reader, 5,600 for a normal one). A bulk read by another program on the
archive drive can then stop all lanes at once. That is the likely cause (about 90 %) of the
standstill of 2026-12-25 10:55Z: 344 of 391 seconds, with a healthy drive and the CPU at
26-38 %.

An existing task keeps its old value, so the runner also raises itself to normal CPU and
disk priority at start and writes one line to `runner.log`:
`process priority: cpu class 0x4000 -> 0x20, disk 1 -> 2 (2 = normal)`. `STILL LOW` or
`NOT raised` in that line means it failed. Workers inherit both values; memory priority
stays low (2 of 5). `nice` changes only the CPU side, not the disk side.

**Do not re-run the installer on the live PC to change the priority.** The live task has a
15-minute restart trigger that the installer does not create, and `-Force` replaces the
whole task. Change only this one value instead (elevated, takes effect at the next start):

```powershell
$t = Get-ScheduledTask -TaskName CryptoMarketDataPlant -TaskPath '\'
$t.Settings.Priority = 4
Set-ScheduledTask -InputObject $t
```

### Wake-from-sleep caveat

The installer sets `-WakeToRun` on the task, but with only an `-AtStartup` (or
`-AtLogOn`) trigger that flag is a **no-op**: there is no time-based trigger for
it to wake the machine for. The task resumes collection on boot/logon, not from
S3/S4 sleep. If you need the workstation to wake on a schedule and resume
collecting, add a time-based trigger (e.g. via `Set-ScheduledTask`); only then
does `-WakeToRun` take effect.

## Per-User Fallback

If you do not want an elevated task:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\install_startup_task.ps1 -TriggerMode Logon
```

This registers an `-AtLogOn` trigger running as the current user at limited
privilege. (Startup mode requires an elevated shell; the installer says so and
points you here if it hits an access-denied error.)

## Runner behavior

`run_ops_runner.ps1` does more than launch Python — relevant when diagnosing a
task that "ran" but produced nothing:

- **Config selection**: prefers `ops.live.local.json`, falls back to
  `ops.live.example.json`. Pass `-ConfigPath` to override.
- **Preflight validation**: the config is parsed before the runner starts. If it
  is invalid JSON, has zero jobs, or has any job missing `name`/`job_type`, the
  script logs the reason to `runner.log` and exits non-zero (so Task Scheduler
  surfaces a failure instead of a silent no-op).
- **Single instance**: a global mutex (`Global\CryptoMarketDataPlantOpsRunner`)
  guarantees only one runner is active. A second invocation logs
  "ops runner already active, exiting" and exits 0 — so a boot trigger firing
  while a logon-triggered runner is already up is harmless.
- **Parallel collection (continuous capture)**: the script passes
  `-CollectorConcurrency 12` (override with the param), enough slots for every
  collector lane (`*-worker` types) to run **simultaneously and continuously**. This
  is deliberate: with fewer slots than lanes, lanes round-robin through the pool and
  each idles a large fraction of the time, leaving coverage gaps. Maintenance jobs
  (quarantine, promote, manifest, cleanup, health) run in the scheduler thread, NOT
  the pool, so they never consume collector slots. A given job is never launched a
  second time while its previous run is still in flight. Default concurrency is `1`
  (fully serial) when the flag is omitted.
- **Continuous segments**: each websocket trades/depth lane sets `interval_seconds: 0`
  and `args.max_segment_seconds: 1800`, so the next 30-minute segment is dispatched at
  the first scheduler tick after the last one finalized (`--poll-seconds`, 5 s: 2.5 s on
  average). A run that ends in an error or within a minute waits at least 5 s
  (`ops.py::_MIN_RERUN_SECONDS`), so a broken lane cannot respawn in a tight loop.
  Keep 5 on REST lanes (they catch up by id), one-shot snapshots and the
  `rotate_at_midnight` liquidation lanes (one segment a day).
  `segment_count` is a real limit on busy lanes, not only a safety ceiling: at 100,000
  frames it ended `kraken-btc-depth`, `binance-btc-trades` and `okx-perp-trades` segments
  early exactly in the busy hours, so those lanes, `okx-eth-perp-trades` and
  `coinbase-btc-trades` use 300,000 (scoring a run that size peaked at 919 MB in a test,
  against 325 MB at 100,000). Every segment border is a hole in a websocket lane. Until
  2026-12-25 it was about 20 s (median 20.7 s on `binance_trades`: 10 s close wait, about
  7.6 s of interval and poll, the rest process start and subscribe); measure it from the
  last `received_at` of one run to the first of the next. A runner restart puts every
  lane in step, so at the next border they close and start together and the holes are
  longer (median 17.5 s, then 8.5 s, on 2026-12-25); they drift apart by themselves,
  so measure a day after a restart. Tuning: raise
  `max_segment_seconds` for fewer reconnects, or lower `CollectorConcurrency` / `max_segment_seconds` if the box strains under
  ~10 concurrent collectors.
- **Heartbeat active set**: `heartbeat.json` reports `current_jobs` — the full list
  of in-flight jobs (`name`, `job_type`, `started_at`) — and keeps `current_job`
  pointing at the oldest active job (or `null` when idle) for older readers. Health
  treats any job in `current_jobs` as in progress, so long-running collectors are
  not mistaken for stale.

## Logs

Default runner log:

```text
G:\market_archive\ops\runner.log
```

Since 2026-09-20 the runner appends UTF-8 through cmd.exe (see the incident
section in ROADMAP); the boot path's marker gives a freshly created log a BOM, the
redeploy path's does not, so read it with `Get-Content -Encoding UTF8`. Older
`runner.log.utf16-until-*` files are the pre-fix mixed UTF-8/UTF-16LE logs. Each
launch marker names the wrapper PowerShell pid, for attributing a
Resource-Exhaustion-Detector (System log 2004) event.

Operational state:

```text
G:\market_archive\ops\heartbeat.json
G:\market_archive\ops\job_runs.jsonl
G:\market_archive\ops\worker_events.jsonl
```

## Check

```powershell
Get-ScheduledTask -TaskName CryptoMarketDataPlant
market-data-plant health --ops-root G:\market_archive\ops --format text
Get-ChildItem G:\market_archive\curated\research\manifests |
  Sort-Object LastWriteTime -Descending |
  Select-Object -First 5 Name,LastWriteTime,Length
```

Point `health` at the **same** config the runner uses. On the maintainer
deployment that is `ops.live.local.json` (it takes precedence when present);
fall back to `ops.live.example.json` only if no local config exists. Checking the
example config when the runner is actually using the local one will report on the
wrong job set.

For the maintainer deployment, `--ops-root G:\market_archive\ops` is the shortest
reliable live check because it reads the runner heartbeat and worker state
directly. The live research manifests are under
`G:\market_archive\curated\research\manifests`; the older
`G:\market_archive\manifests` folder is not the live-readiness location unless a
custom config points there.

## Deploying code changes (restart the runner)

The runner reads its config and in-process Python code at startup. Collector
subprocesses can pick up pulled code at their next segment. **Merged is not
fully deployed.** Pull only reviewed current main into the live checkout; do not
run an older restart script.

From elevated PowerShell in that checkout:

```powershell
.\scripts\redeploy_runner.ps1           # preflight only; no restart
.\scripts\redeploy_runner.ps1 -Apply    # one SYSTEM-task stop/start
market-data-plant health --ops-root G:\market_archive\ops --format text
```

The script validates the existing root `CryptoMarketDataPlant` task, SYSTEM
principal, IgnoreNew setting, exact wrapper/config/root, capacity and fresh
heartbeat before stopping anything. It never matches processes by venv path,
kills a PID, deletes a lock, edits a config or starts an ad-hoc runner. A shared
Python environment is not proof of plant ownership.

After Stop is attempted, a `finally` path waits at most 15 seconds for the task
to settle and attempts Start even if Stop or that observation fails. There is no
post-stop process inventory or logging prerequisite. It then checks for a new
runner identity and two advancing fresh heartbeats for at most 60 seconds. This
bounds observation, not uptime: OS failure, host termination or a failed task
start can still prevent recovery. If IgnoreNew discarded Start during a delayed
Stop, the verification loop issues at most one Start-only reconciliation after
the task becomes Ready, provided no new runner identity has been observed. It
never repeats Stop or restarts an observed new failed runner. A timeout is not
success and must not trigger
another Stop. Inspect the task and runner log; if the task is stopped, complete
the pending Start only. Do not reset any evidence lease.

Every restart interrupts collection. A clean segment boundary and no data loss
are **not guaranteed**. Preserve the interval as a coverage gap; poll/backfill
capability differs by lane. Health returning OK does not fill the historical gap.
The October 7 interruption exposed this: an unrelated research process sharing
the venv held the old helper's post-stop guard, followed by interrupted recovery.
Tests now cover preflight failure, failed Stop, failed stop observation, failed
Start, failed verification and dry-run, with task operations mocked.

## Backfilling stream-depth replay

`replay_summary.json` is written by the collector at segment-collection time, so
runs collected **before** a replay-logic change keep their old verdict. To rescore
the already-collected Coinbase/Bybit/Kraken depth backlog with the current logic
(e.g. after the multi-anchor / Kraken depth-bounded fix) and promote what now
qualifies:

```powershell
# Dry run first — read-only, regenerates nothing, just reports counts:
market-data-plant backfill-stream-depth --raw-root G:\market_archive\raw\market

# Apply — regenerate each run's replay_summary.json AND promote the replayable ones:
market-data-plant backfill-stream-depth --raw-root G:\market_archive\raw\market --apply
```

Defaults cover `coinbase_depth`, `bybit_depth`, `kraken_depth` (override with
`--source`), the most recent `--limit 200` runs within `--max-age-hours 720`, and
promote into the curated `market_replayable` root. Runs younger than
`--min-age-hours` (default 1 h) are left alone — they may still be receiving
events, and a premature summary gets promoted partially and permanently. So a
one-shot re-score after a replay-logic change does NOT regenerate the newest
1–2 finished runs; either run the command again an hour later or pass
`--min-age-hours 0` once you are sure no segment in the lane is still open
(`backfill-replay` for Binance depth has the same flag and default). Note that
`--apply` promotes on whatever summary a run carries, so a run the floor skipped
is promoted on its OLD-logic verdict. The backfill does **not** touch
the live collector; it only reads raw runs and writes curated Parquet, so it is safe
to run while collection continues.

## Repairing truncated promotions

Until 2026-09-08 the hourly score jobs could score a segment the collector was
still writing, and the promoter then indexed that partial run for good (about a
third of promoted runs on every trades/depth lane; see the 2026-09-07 audit in
`ROADMAP.md`). Raw is intact, so `repromote-short-runs` repairs a lane from it:

```powershell
# Dry run: which runs are short (promoted_rows < 98 % of raw clean rows) and
# what would happen. Reads raw from the hot tier, then the ONE cold root given.
# Cold tier = I:\market_archive_cold since 2026-09-17 (mirrored to J:); runs
# offloaded 2026-06-14..2026-09-17 are under D:\market_archive_cold (static).
# The CLI takes a single --cold-root today: run once with I: for runs offloaded
# after 2026-09-17 and once with D: for runs offloaded before; a run whose raw
# is on neither the hot tier nor the given root is skipped, never edited.
market-data-plant repromote-short-runs --target-root G:\market_archive\curated\research\trades_replayable `
  --lane hyperliquid_wallet_flow --cold-root I:\market_archive_cold\raw\market

# Apply (owner-gated per lane): delete the run's curated part-files, re-promote
# every raw row, append a superseding _promotion_index row. Same single-root rule.
market-data-plant repromote-short-runs --target-root G:\market_archive\curated\research\trades_replayable `
  --lane hyperliquid_wallet_flow --cold-root I:\market_archive_cold\raw\market --apply
```

Safety properties: a run is skipped (never partially edited) when any of its
part-files also holds another run's rows, when the rows found on disk do not
equal the index's `promoted_rows`, or when raw is missing on both tiers. The
apply order is delete-then-write, so an interrupted repair leaves the run
absent from curated with a stale index count and the next dry-run shows it
short again. Runs younger than `--min-age-hours` (1 h) are left to the live
scorer floor. Safe to run while the plant is up: part-file names are unique
and the index append is line-atomic; a research reader scanning the exact
partition at that moment may see the run vanish and reappear within seconds.

## Remove

```powershell
Unregister-ScheduledTask -TaskName CryptoMarketDataPlant -Confirm:$false
```

## Reading optional-evidence diagnostics in ops results

A `bybit-depth-worker` job can succeed while its optional session evidence
fails. Its ops job result message then ends with
`optional_evidence_unavailable=<tokens>` (up to eight distinct tokens, sorted).
Since 2026-10-08 a failure inside the terminal publication window also names
the call the writer was in. Before the record loop (claim, headroom probe,
journal open): `terminal_stage_capture`. Record loop: `terminal_stage_queue_wait`,
`terminal_stage_lease_check`, `terminal_stage_headroom`,
`terminal_stage_journal_write`. After the sentinel: `terminal_stage_journal_fsync`,
`terminal_stage_headroom`, `terminal_stage_lease_checkpoint`,
`terminal_stage_raw_accounting`, `terminal_stage_manifest_encode`,
`terminal_stage_manifest_write`, `terminal_stage_manifest_rename`.
`writer_close_timeout` plus a stage token means the writer was still inside
that stage when the two-second wait ended; `LeaseRefused` plus a stage token
means the lease expired or refused during that stage; `OperationalError` plus a
stage token is control-state contention with a concurrent claim (the slot is
spent, the clock is not at fault). `writer_close_timeout` with
`terminal_stage_manifest_rename` and an existing `manifest.json` means the
rename syscall outlasted the wait: the manifest is valid if it verifies offline. A published
`session_evidence/manifest.json` carries `terminal_timing_ms` per completed
stage and `raw_accounting` (`streamed` or `reread`).

Do not reset a lease, rebuild a manifest or restart the runner in response to
these tokens. Inventory the run and verify it offline with
`verify_session_evidence` / `verify_bybit_references`; a `manifest.tmp` without
`manifest.json` is not a manifest.
