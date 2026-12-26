# Roadmap

**This file is the single source of truth for plans and open work.** It is
maintained by the project manager (Claude) and updated in every session that
changes scope or state. Companion docs:

- [`README.md`](README.md) — what the plant collects *today* (capability snapshot)
- [`STANDARDS.md`](STANDARDS.md) — the data contract (schemas, replayability, retention)
- [`docs/HISTORY.md`](docs/HISTORY.md) — resolved-work narrative (what was fixed, and why)

Last updated: **2026-12-26**.

> **Operating mode — safe shaping (owner directive, 2026-07-04).** No extended
> building on Claude's initiative: no new venues, lanes, or instruments, no big
> refactors, no new subsystems. Active work is plant health and audits,
> observability, retention and hygiene, small low-risk fixes, and clean
> documentation. Expansion items below are tagged **PARKED** and need an
> explicit owner ask to start.

---

## Fix - OKX ends websocket port 8443 on 2027-01-11 (PR #119, live 2026-12-26)

**Cause.** All 9 OKX lanes (4 trades, 4 depth, 1 liquidations) connect to `wss://ws.okx.com:8443`. OKX retires that port
for the public internet on 2027-01-11 (changelog, read 2026-12-26) and sends notice 64010 on every 8443 connection. The
collector dropped that frame without a log line, so nothing here warned.
**Change.** Port 443 (default) in `_OKX_WS_URL`; a venue `notice` frame is now a warning in the worker log.
**Checked 2026-12-26 from this PC**, both ports at once for 25 s (trades spot and swap, books5, liquidation-orders): 443
of 443 trade ids on both ports, equal counts on the book channel, no notice on port 443. No liquidation came in that time.
**Live since 2026-12-26 13:00:07 UTC.** One minute later all 9 lanes wrote and no connection to port 8443 was open
(`netstat`). **On 2027-01-11 and 12:** all 9 lanes still write.

## Fix - low disk priority let other programs freeze every lane (PR #118, live 2026-12-26)

**Cause (about 90 % sure).** The startup task runs at Task Scheduler's default priority 7, so the
runner and all workers have LOW disk priority. While normal-priority requests keep a drive busy,
Windows lets low ones through only slowly (test on drive C: of this PC: about 30 reads a second for
a low reader, 5,600 for a normal one). On 2026-12-25 from 10:55:29 to 11:02:00 UTC a recursive grep
over `G:/01-active` (another session on this PC) held back every lane: 344 of 391 s of standstill in
66 pauses, process starts up to 163.5 s, drive healthy, CPU 26-38 %. The same pattern fits the
freezes of 2026-12-25 01:42, 02:27 and 23:03-23:15 UTC. Not proven: Windows does not log disk use
per program, and the search ran 4 minutes before and 3.5 minutes after the freeze without stopping
anything.

**Change.** The runner raises itself to normal CPU and disk priority before the first worker
starts (`process_priority.py`; workers inherit both). The installer now sets `-Priority 4`.

**What may get worse.** 50 other enabled scheduled tasks start from G: and stay at priority 7, among
them `Binance IV Collector`, `deribit-options-tape` and `HL-SQD-fills-daily`. Until now they shared
the slow line with the plant; now they can wait behind it. Not measured yet (G: carried 250-460
requests a second in a quiet 16 s sample on 2026-12-26). Guard number: `Binance IV Collector`
normally takes 32 s. If it more than doubles, give the collecting tasks priority 4 too (owner's
yes). The hourly `archive-offload-cold` copy (longest pass so far 71 minutes) now also runs at
normal priority, on G: and on the cold drive.

**Deployed.** One restart with `scripts/redeploy_runner.ps1 -Apply` at 2026-12-26 13:00:03 UTC, runner pid
99488 -> 78800 (created 13:00:07), right after the one-day check of PR #116. `runner.log` has
`process priority: cpu class 0x4000 -> 0x20, disk 1 -> 2 (2 = normal)`; the runner and all 43 workers went
from base priority 6 to 8 (`Get-Process`). All lanes were back within 10 s. Separate and
still open: the installer does not create the live task's 15-minute restart trigger, so a task
rebuilt with it would not bring a dead runner back.

**Prediction, from 2026-12-27 to 2027-01-02** (at the first segment borders after a
restart all lanes pause together anyway: 12 s on 2026-12-25 13:26 UTC). Process starts over 20 s:
74 in 34 days, on only 6 of those days -> 0 while all lanes pause together. Slowest 1 % of the
quarantine jobs: 2.8 s -> under 1 s. A quiet week proves nothing: 14 of the 28 seven-day windows before the fix
had no such start either, so the check counts only if another program read G: in bulk at normal
priority in that time. If the lanes freeze during such a read, the cause above is wrong. Undo:
revert the commit and redeploy.

---

## Fix - ids lost inside runs and at every segment border (PR #116, live 2026-12-25)

A read-only review of the whole plant (2026-12-25, one reviewer per subsystem, findings
checked against the code and the stored runs) found one cause behind most missing trade
ids and one behind the border holes; the story is in `docs/HISTORY.md`. Owner approved
both packages the same day.

**Deployed.** Code: live checkout pulled to `3ea3767` at 11:45:21 UTC. Config: one restart
with `scripts/redeploy_runner.ps1 -Apply` at 12:56:40 UTC, runner pid 69024 -> 99488
(backup of the old config: `ops.live.local.json.bak-20261225-gap-fixes`). All 43 workers
were back within two minutes; the restart itself cost 7-19 s per websocket lane.

| Part | Live when |
| --- | --- |
| `ping_timeout` 60 s and `close_timeout` 1 s on all three live connects | next segment after the live checkout is pulled |
| Binance spot depth: batched fsync, and a failed reopen ends the run cleanly instead of crashing | next segment |
| `reconnect_count` and `last_disconnect_reason` in `metrics/summary.jsonl` | next segment |
| a job that fails or ends within a minute waits at least 5 s even at interval 0 | runner restart |
| config: `interval_seconds` 0 on websocket segment lanes; `segment_count` 300,000 on five busy lanes; `max_clock_skew_ms` 6 h on `score-binance-perp-trades`; `idle_timeout_seconds` on the two Binance spot trades lanes; `fsync_interval_ms` 1000 on the two Binance spot depth lanes | runner restart |

First measurements, same day (last row of one run to the first of the next, all 29
websocket trades and depth lanes):

| Part of a border, median | code only (12:16-12:56) | code + config, 1st border (13:27) | 2nd border (13:57) |
| --- | --- | --- | --- |
| last row -> job finished (close, scoring) | 0.8 s | 9.9 s | 2.0 s |
| scheduler wait | 8.0 s | 3.1 s | 3.1 s |
| new job -> first row | 2.3 s | 4.8 s | 3.6 s |
| whole hole | 11.4 s | 17.5 s | 8.5 s |
| `binance_trades` / `binance_depth` | 12.9 / 10.9 s | 17.2 / 23.9 s | 6.6 / 10.5 s |

The scheduler wait fell as planned, but **the restart put all 29 lanes in step**: they
closed, scored and started in the same seconds and waited for each other. That was not in
the plan. It wears off by itself: at the second border it was mostly gone, and after the
2026-12-19 restart the segments finishing within 10 s of each other went from 18 (median)
in the first hour to 3 after ten hours and 1 after a day. So judge the holes a day after a
restart, not before.

Of the 40 runs the restart cut, 37 were scored replayable by the hourly scorers at the
14:08 UTC check and none was rejected; one was still under the one-hour minimum age and two
belong to option snapshot lanes, which have no verdict.

**One-day check (2026-12-25 12:56:44 to 2026-12-26 12:56:44 UTC).** 17,943 job runs succeeded, 2 failed (one
Binance futures REST call; one offload pass with a single `Permission denied`, clean at the next pass). Median
hole at a border: `binance_trades` 6.0 s (46 borders; 20.7 s before, about 7 s expected), all 29 lanes 6.9 s
(116 borders of the last two hours). The lanes fell out of step as expected: 21 neighbours within 10 s in the first
hour, 3 from the tenth hour on. Two things were not as expected. (1) Two freezes: holes of 70-129 s on seven
lanes at 22:28-22:32 UTC and 484 s on `coinbase_depth` at 23:08-23:16 UTC, both before PR #118 was live. (2)
`coinbase_depth` keeps a median hole of 25 s: closing its run takes 22-52 s, on the other lanes 0.2-6 s. Not
examined yet.

Baselines (measured 2026-12-25) and the check one week after the restart:

| Measure | Before | Expected |
| --- | --- | --- |
| hole between two `binance_trades` segments, median | 20.7 s | about 12 s with the code, about 7 s with the config |
| `binance_trades` ids lost at borders | 2.41 % (12-04..12-24) | under 0.7 % |
| `binance_trades` ids lost inside runs | 1.3 % (30 days) | under 0.5 % |
| Binance spot depth without events per normal day | 17.5 / 16.3 min (BTCUSDT / BTCUSDC) | under 7 min |

Watch on the first busy day: memory while a 300,000-frame run is scored (919 MB peak in a
test; five lanes). If a number does not move, read `last_disconnect_reason` first.
Not part of this: larger write batches on the trades lanes, a check of the OKX id chain,
re-scoring old runs, refilling Binance trades from the public files (each needs an owner
yes; the first two change STANDARDS).

## Fix - wallet-flow overlap fills repeat once per offload cycle (PR, 2026-12-21; not deployed)

PR #114 (live since the 2026-12-19 15:56Z segment) stopped the restart from the
cohort floor, but resumed at durable high-water - 300 s overlap with a dedup set
that no longer held the overlap fills once their run was offloaded. Measured over
every run started 2026-12-19 15:56Z or later (trade ids checked against every
earlier run on G:, I: and D:): 1,808 of 9,864 clean rows (18.3 %; 2026-12-20 alone
1,808 of 8,295, 21.8 %) were repeats, all of them the
first poll of a `durable_state` start (7 idle wallets: 1,723 + 27 + 24 + 17 + 12 +
4 + 1); no new fill was received more than 2 h late. The 1,723 are one wallet's
dense burst (> 2,000 fills within the 300 s window, a capped page). The "durable
high-water lags the high-water" reading is not a lag: the in-memory high-water also
advances over capped pages of non-target coins. The curated promoter copies runs
whole (`promotion.py` 163-173, no row dedup), so each repeat lands in curated
again. Fix (branch `claude/wallet-flow-boundary-dedup`): persist the boundary fill
ids (`durable_boundary_fills`, STANDARDS 4.7 correction 2026-12-21). Check the day
after deploy: repeats in hot runs started after the deploy segment drop from about
1,800/day to 0 (only fills missing from the boundary, e.g. a wallet that never had
a recorded boundary). Collector subprocess code: live at the lane's next segment
after the live checkout is pulled; no runner restart. **Not done, owner-gated:**
the curated dedup repair (see Decision queue).

## Fix - offload skips runs that are still open (PR, 2026-12-19; not deployed)

`archive-offload-cold` judged eligibility from the run dir's start time only, so
after `min_age_days` 4 -> 1 (2026-12-10) a rotate_at_midnight liquidation run
(open 24-25 h) could be copied while its worker was still writing. Hit 2026-12-15:
`bybit_perp_liquidations_solusdt/20261214_001842` grew after the copy and every
hourly pass since ends in `cold_target_mismatch` (job status error). The fix: a
run younger than `open_run_max_hours` (default 27 = the 25 h midnight-rotation
subprocess limit + 2 h) moves only when its `metrics/summary.jsonl` ends in a
non-progress row and nothing in it changed for 10 min; otherwise it is reported
as `skipped_open_run` (not a failure, no index row). Older runs move as before,
so a crashed run waits at most until the bound. Marker-less snapshot lanes
(`deribit_options`, `binance_options_chain`, `hyperliquid_universe_positions`)
move up to 3 h later than today. In-process runner code: live only after the
owner's elevated runner restart. The wedged run still needs the owner's manual
cold-tier repair (PR body); the code adds no self-heal of existing cold copies.

## OI receipt-order scoring correction (approved/deployed 2026-11-12)

The audit's sparse curation has a reproduced cause: three fixed BTC/ETH/SOL raw
runs contain 32/19/26 adjacent venue timestamp regressions, up to 1.989/2.121/2.223
seconds. Receipt clocks never regress and raw-to-clean clocks match. The scorer's
exchange-order assumption rejects whole structurally captured observation runs;
the source's internal reason for its timestamp regressions is not established.

Approved STANDARDS v20: OI requires per-product ordered receipt timestamps,
explicit timezone-aware clocks, matching identity, finite nonnegative OI with no
price, and the unchanged finite clock-skew bound. Original venue regressions are
counted in informational diagnostics. Both clocks, duplicate observations and
capture order survive unchanged. Funding's exchange-order requirement remains.
Synthetic regressions include missing/naive clocks, receipt reversal, identity,
invalid quantities, skew, mixed metric types and actual Parquet promotion with
both clocks preserved. Existing quarantine indexing still blocks promotion.

**Owner approved the contract and forward deployment on November 12.** PR110
merged as `0885199` after green Windows 3.11/3.12 CI and independent review. Live
main was pulled; the pinned fixed SYSTEM-task restart passed preflight and
verified runner PID 103660, created 15:47:12 UTC, with an advancing heartbeat and
166 jobs. No new poll cadence, lane or source. Historical quarantines remain
excluded; any recovery is a separate inventoried repair.

**Forward verification passed November 15 at 21:12 UTC.** One recent finalized
run per symbol contains 1,394 BTC / 1,389 ETH / 1,400 SOL observations (4,183 total).
Replay and promotion counts agree; curated provenance and exact original
venue/receipt timestamp multisets match the unchanged clean files. All three
runs use the new replay mode. This is a bounded end-to-end sample, not a claim of
continuous coverage or recovered history. Private receipt: Second Brain
`04 - Logs/oi-v20-deployment-20261112/forward_verification_20261115T211236Z.json`.

The original November 12 verifier was interrupted by the documented PC crash
around 16:00 UTC and never produced a final receipt. The SYSTEM task recovered
after reboot. Bybit BTC depth and Binance perp trades had initially encountered
reused-PID stale locks; the post-reboot record reports recovery, and both workers
have fresh running heartbeats in the November 15 check. No PID kill, manual lock
deletion or plant restart was performed for this verification. Next scheduled
operations audit: November 17 (DONE LATE 2026-12-18, see Dated operational checks);
historical OI repair remains a separate decision.

Documentation-closeout CI exposed an existing lease contention test assumption:
Python 3.11 twice refused all six concurrent callers, with no successful claim.
The lease uses nonblocking locks and does not promise a winner. The test now
checks bounded durable reservations and successful-claim provenance, including a
deterministically locked database that must refuse all claims. Sequential
availability tests remain. No production lease behavior or data contract changed.

## Finding - per-lane loss and causes of the 2026-10-06/07 outages (2026-10-24)

**Loss inventory** (read-only; coverage = first..last `received_at` of each cold raw run,
gaps > 120 s, window 10-06 12:00 -> 10-07 15:00 UTC). Every streaming lane lost the same
two windows: **10-06 15:05:04 -> 16:00:16 (55 min)** and **10-07 00:02:46 -> 13:38:31
(13 h 36 m)**, 14.52 h in total, on every trades, depth, funding and OI lane. The first post-
restart runs start at restart time (e.g. `binance_perp_trades` first aggTrade
13:38:21), so nothing was back-filled: the gap is permanent in the plant. Exceptions:
`hyperliquid_wallet_flow` re-polled by time window and its 13:38 run carries 3,962 fills
dated inside the 10-07 gap (recovered as far as the API window allows; plus 2-5 min gaps
at 17:29, 18:27, 20:30 on 10-06); the Bybit liquidation lanes stopped 23:34 on 10-06,
~28 min earlier than the rest; the HL WS trades lanes only started 13:51 on 10-06 (not a
loss). Trades for Binance, Bybit and OKX in both windows are re-buyable from the venues'
public daily dumps; depth, funding/OI snapshots and Coinbase/Kraken/MEXC trades are not.

**10-06 15:05:04 UTC - probable cause: Windows servicing the Codex desktop app (MSIX).**
That runner (pid 45532) was not the SYSTEM task: `redeploy_runner.ps1` started it at
13:51 UTC from an elevated PowerShell launched by an agent session
(`logs/redeploy-hl-trades-20261006.log`). At 15:04:25-15:05:06 UTC the Application log
shows the Codex sandbox service stopped, package `OpenAI.Codex_26.930.4958.0` removed and
`26.930.3930.0` started; the runner and every worker vanished at 15:05:04 with no
`worker_stopped` events (abrupt tree kill). Windows terminates processes that carry a
package's identity when it services the package; an agent shell running inside the
Codex app would pass that identity to everything it launches. Not proven (no
process-creation audit), but the timing is to the second. Lesson, already the rule since
PR #101: restart only through the SYSTEM task, never from an agent's process tree.

**10-07 00:02:46 UTC - cause NOT found.** Unlike 10-06 this was a graceful drain: workers
ended their segments with `deadline_reached` and `worker_stopped: completed` between
00:02:30 and 00:02:46, i.e. the runner was asked to stop. No agent transcript (Claude
`~/.claude/projects`, checked 23:40-00:06) issued a stop; no package servicing. Nearby:
Chrome Remote Desktop client connected 00:00:55 UTC; Tcpip 4231 (ephemeral ports
exhausted) at 00:04:59 UTC. The 13.6 h duration is the known part (an unrelated venv
process held the old helper's post-stop guard; fixed in PR #101). The Task Scheduler
operational log is disabled, and the task definition is not readable unelevated. To
close it next time: an elevated session should (1) `wevtutil sl
Microsoft-Windows-TaskScheduler/Operational /e:true`, (2) dump the task XML (principal,
settings), (3) consider logging the stop reason/signal in `run_ops_runner`.

## Alt research panel, phase 1: configured and disabled (2026-10-13)

Four Bybit USDT perpetuals (XLMUSDT, GRAMUSDT, TRXUSDT, MEGAUSDT; selection rule and
snapshot in the local, untracked factory docs) get trades and depth lanes on the existing
Bybit linear workers, each with its own `source_suffix` dir, quarantine, promoter and
score job, plus a daily raw-only universe snapshot lane (STANDARDS 4.17). Everything
ships `enabled:false`; the pool cap is untouched in this change. Activation is a separate
staged decision (local rollout ticket): stage one is one symbol plus the snapshot
(3 lanes), the cap must become enabled lanes + subset + 2 in both runner scripts, and the
canary carries explicit duration and byte caps with verified stop and drain. No
assumption about these lanes' volume relative to the BTC lanes is made.

## Alt canary controls: bounded stage one, default off (2026-10-13)

The stage-one canary (one symbol's trades and depth lanes plus the daily universe
snapshot) now has code-enforced bounds: STANDARDS 4.18, module `crypto_collector.canary`,
runbook `docs/alt_canary_runbook.md`. One prepared, immutable attempt with a job-identity
digest per lane; a 24 h deadline from the first grant, clamped into every segment and
into the idle wait; a shared 2 GiB allowance across raw, clean, quarantine, metrics and
the snapshot, reserved in 16 MiB chunks before writing with a 4 MiB per-frame margin and
a recorded overshoot; sampled headroom at every chunk and in a read-only preflight that
also refuses enabled promoters for canary sources; an exact-worker stop by pid plus
creation time (dry run by default, terminate only on request); immutable per-grant
receipts and a final receipt. Nothing is enabled: the example config carries no
`canary_control`, the live checkout is untouched, no canary was prepared or launched.
Known limits, stated in 4.18: a refused worker holds its slot for the bounded hold
instead of exiting at once, the duration bound covers the worker loop only, and the
accounting counts bytes as written (no compression credit). Activation is the owner's
call: the runbook checklist is the next step.

## Bybit terminal publication repair: streamed raw accounting + stage diagnostics (2026-10-08)

The owner-authorized v2 source trial (two slots, immutable hour) ended 0/2
admitted on 2026-10-08. Run 1 wrote its terminal and three reference records,
then failed `writer_close_timeout`; run 2 expired before its terminal record
(2 x 1800 s plus the ~15 s inter-segment gap and terminal reference work do not
fit 3600 s). Neither run is admitted; no manifest was rebuilt, no lease reset,
no new capture. Ordinary collection and post-trial health were unaffected.

Mechanism, demonstrated offline: the two-second terminal wait covered ten
sequential blocking stages, among them a full reread + SHA256 of every raw file
(34 MB for run 1) and three durable SQLite checkpoints. Which stage stalled on
October 8 is unknown and not provable from today's timings (a warm reread of
run 1's raw file takes about 0.1 s now; a cold cache, a busy disk or a scan of a
freshly written file are plausible, unproven contributors). A hermetic test that
forbids any raw reread at terminal fails on the pre-repair tree and passes now.

Repair (STANDARDS v19, default-off lane; cadence, lease length, admission and
economic gates unchanged): the raw sink keeps a streamed per-file account of the
bytes it wrote; terminal publication checks it against the closed files' names
and sizes instead of rereading; after the drain exactly one durable control
checkpoint remains (clock-only and read-only checks after file I/O, which still
refuse an expired or externally stopped trial); the writer names its stage,
so a failure retains `terminal_stage_<stage>` next to the reason in the ops job
result, and a published manifest records per-stage timings. The offline
verifier is unchanged and still rereads and rehashes everything; synthetic
end-to-end sessions (lease + references + admission) pass, and tamper negatives
(raw byte, rehashed manifest, missing file, journal append, dropped reference,
tmp-only manifest) refuse. Stage stalls, expiry during terminal I/O, writer-slot
release and second-segment continuation are tested with events, not sleeps.

**Merged is not deployed.** The live config still carries both evidence flags
pointed at the spent v2 lease, so every Bybit depth segment claims, is refused
(`LeaseRefused`) and collects ordinarily; this change does not alter that. Once
the live checkout is pulled, collector subprocesses pick the new code up at
their next segment without a runner restart (the in-runner ops harvesting is
unchanged). Trial sizing is a reviewable proposal only
(`docs/evidence_trial_sizing.md`, decision queue); no lease, flag or trial is
created by this work.

## Bybit terminal evidence and restart recovery (2026-10-07)

The owner-approved bounded source trial spent both slots and expired on time;
ordinary collection continued. Both runs lacked terminal evidence manifests.
The first journal contained its terminal and reference events; its publication
failure reason was lost because successful child stderr was discarded. The
second hit the immutable deadline before terminal completion. Neither run is
admitted; no retrospective manifest, renewed lease or new capture is part of
this repair. Raw/clean replay contracts and economic gates remain unchanged.

Offline fixes: stream the journal hash/counts instead of rereading the complete
journal during the two-second terminal window; retain bounded optional-evidence
failure tokens in successful ops results. The first run's historical cause
remains unconfirmed; present-day file-hash timing cannot establish past latency.
Raw hashing and slow OS I/O can still cause terminal refusal. Tests retain the
fail-closed slow-I/O and lease-expiry behavior and independent hash validation.

Restart recovery: replace the old PID-sweep/ad-hoc launcher with preflight plus
one existing SYSTEM-task transaction, default dry-run (`-Apply` to restart).
A shared venv is never treated as process ownership. Once Stop is attempted,
Start is attempted in finally even if the bounded stop-state observation fails;
verify new runner identity plus advancing heartbeat afterward. If IgnoreNew
discarded Start during a delayed Stop, reconcile Start once on Ready before any
new runner identity is observed. No fallback
process, repeated Stop, PID kill or lock removal. This addresses the October 7
outage caused by an unrelated backfill holding a post-stop guard. Lost intervals
remain gaps even after health recovers; see the updated Windows runbook.

Validation: 802 tests passed, 5 skipped locally; ruff and diff checks pass.
Independent code/security review found a delayed-stop/IgnoreNew race; a bounded
Start-only reconciliation and synthetic regression resolved it. Reviewer approved
the corrected delta. Windows Python 3.11/3.12 CI remains the merge gate.
Deployment: no live pull, restart, configuration change, new lease, paid dispatch
or outcome read in this work. A merge does not deploy these fixes.

## Finding + fix - wallet-flow re-emits offloaded fills (2026-12-18 audit, fix 2026-12-19)

The start-up durable scan only reads hot runs. Since `archive-offload-cold`
`min_age_days` went 4 -> 1 (2026-12-10), any wallet idle for about a day has all its
rows in the cold tier, so its next segment restarted `userFillsByTime` at the cohort
floor (2026-08-09T00:45:48Z) and re-emitted every fill missing from the hot dedup
set; the copies then landed in a hot run and the cycle repeated a day later.
Audit measurement: 449,684 of 646,444 clean rows emitted 11-28..12-18 were repeats;
curated wallet-flow held 1,785,525 rows / 899,004 distinct trade ids. Fix (PR, this
change): a per-wallet `durable_highwater_timestamp_ms` from finished replayable runs
is persisted in `_collector_state.json` and the cursor resumes from
max(hot, durable) minus the overlap (STANDARDS 4.7 correction 2026-12-19); no
contract change. **Not done, owner-gated:** repairing the duplicate rows already in
curated; until then readers must dedup wallet-flow on `trade_id`. Deploy: collector
subprocess code, live at the lane's next 30-minute segment after the live checkout
is pulled (no runner restart needed).

## Finding + fix - wallet-flow "silent stalls" were TWAP slice fills (2026-10-06)

The open audit question (why one cohort wallet stopped receiving fills for days
while the lane kept running, 2026-09-14 and 2026-09-15..19) is answered. Every
fill the node backfill recovered for wallets 1 and 4 (2,331 rows) has a zero
transaction hash, i.e. it is a TWAP slice. Wallet 4's poll history shows the
poller healthy throughout: uncapped responses of up to 1,977 rows, zero new
target rows, because those rows were its alt-coin fills. Querying the public API
today for 2026-09-15 22:02 -> 09-16 09:01 returns 0 of the 563 missing fills in
that window, while `userTwapSliceFills` returns all 108 missing fills that fall in
its current range. So `userFillsByTime` simply never serves TWAP slices.

Fix (this PR, collector-side, reaches the lane at its next segment): every 5th
poll the poller also reads `userTwapSliceFills` per wallet; new slices are emitted
with `raw_type="userTwapSliceFills"`; they never move the fills cursor; the
replay gate orders per (wallet, endpoint stream), so slices only need to be
monotonic among themselves; a late slice older than the run's newest emitted slice
is deferred to the next run; a full window that no longer overlaps the last seen
slice (also across restarts) is flagged `window_gap`. Both keep the poll
incomplete. **STANDARDS v18** (replay ordering semantics changed for this lane;
row schema and partitions unchanged). Measured 2026-10-06: wallet 1 has 1,610
target TWAP slices in its current window (newest 8 h old), none of them captured
before this fix. Slices older than the oldest hot run plus 6 h are never emitted,
because the start-up dedup scan cannot see offloaded runs.

**Deployment: merged is not fully deployed.** Collectors pick the change up at their
next segment after the live checkout is pulled. The runner's in-process scorer keeps
the pre-v18 per-wallet gate until the next guarded runner restart (owner at the PC,
UAC). Until then a crashed segment holding TWAP rows may be quarantined and
re-fetched (STANDARDS 4.7). **Owner action: one guarded restart at a convenient
time.**

Consequence: the node archive (`node_fills_by_block`) that measured these gaps
stopped on 2026-09-26 (AWS account closed), so TWAP fills between 2026-09-26 and
this deploy that have left the 2,000-slice window are unrecoverable, and the
lane has no completeness oracle any more. The 2026-09-14 loss "while its
high-water advanced" on wallet 4 is the same mechanism.

## Bounded optional evidence lease - offline implementation (2026-10-04)

The factory's independent reviewer accepted the NO-GO activation specification.
This slice implements its default-off stopping mechanism: a separately prepared
durable trial ID/control ledger, two nonrefundable segment reservations, 1040 MiB
total additional logical evidence allowance, and an immutable one-hour deadline.
Clock reversal, missing/corrupt state, exhausted slots, insufficient headroom and
metadata overflow refuse optional evidence while ordinary market rows continue.
See STANDARDS 4.16 for crash, cross-process writer, metadata and clock semantics.
Two slots within one hour do not promise two full 1800-second segments. Failures
before a durable grant, including prior-writer refusal, remain coverage gaps;
committed slots cannot be retried or recovered by offloading run artifacts.

Implementation is tested only with synthetic data. Activation remains NO-GO:
retention disposition, separately scoped activation, fresh readiness checks and
observed source completeness are still required. No live flag, restart, transfer,
paid agent/API dispatch, outcome scan, holdout release or economic admission.
The frozen PR95 capacity preflight and prior research attempt budgets stay intact.
Independent code/security review found a deadline race after blocking control
checkpoint I/O; post-I/O clock and publication checks fix it, with synthetic
regressions. Reviewer approved the fix and integration with the newer Hyperliquid
lanes. Combined local suite on October 6: 776 passed / 5 skipped; ruff and diff
checks pass. Windows Python 3.11/3.12 CI remains the final merge gate.

## Owner decision + build — Hyperliquid public WS trades lanes with wallet pair (2026-10-06)

**Owner approved 2026-10-06** (explicit ask, so the safe-shaping "no new lanes" mode
does not apply). Lanes 45-47 `hyperliquid-{btc,eth,sol}-trades` (job type
`hyperliquid-trades-worker`, STANDARDS 4.15): keyless public WS `trades` subscription
per coin, keeping the `users` = `[buyer, seller]` wallet pair on every print. Why: the
Hyperliquid S3 fill archive stopped at 2026-09-26 when the AWS account was closed, and
a BSc thesis (HL wallet-level positioning -> BTC realized-minus-implied vol) needs
wallet-attributed trades through a Nov-2026 holdout; the hourly universe position
sweeps (lane 44) re-anchor positions and this tape carries the flow in between.

Contract choices: reuses the v2 `trades` row and the `none_native` stream verdict (no
STANDARDS_VERSION bump, compatible lane addition); prints without a valid wallet pair
are quarantined (`invalid_users`); `product` = `<COIN>USDC` so the curated partition
(`instrument=BTCUSDC`) never mixes with the wallet-flow lane's `instrument=BTC`;
the unflagged subscribe snapshot (~30 recent prints per connect) is tagged by the
collector and quarantined as `subscribe_replay`. Each lane has its quarantine,
promote, score and `archive-offload-cold` entry in the live config. Concurrency
46 -> 49 in both runner scripts. **Forward-only**: the WS has no history, so the
2026-09-26 -> 2026-10-06 window stays a hole on this source.

Open: (1) curated completeness check for lanes 45-47 after the first day (grade B is
inherited from the other `none_native` WS trades lanes until then); (2) whether a
node-archive (`node_fills_by_block`) backfill of the 09-26 -> 10-06 hole is wanted is a
separate owner decision.

---

## Optional evidence budget and headroom guard (2026-09-27)

Owner-authorized follow-up to the capacity no-go: explicit per-lane 1..512 MiB
journal cap (64 MiB default) and 100..4096 GiB free-space floor (100 GiB default).
The writer checks the remaining full journal budget plus the floor at startup,
every approximately 1 MiB, and before finalization. Low/unknown space disables
optional evidence while market writes continue. Probes remain on the bounded
journal writer; no new lane, network endpoint, retention action or live flag.
STANDARDS v16 documents the additive resource telemetry and its limits.

Synthetic tests cover exact thresholds, dropping space, probe exceptions/stalls,
512 MiB accounting without large writes, CLI/central dispatch, invalid values,
legacy manifest compatibility and disabled-path isolation. Local full suite:
737 passed / 5 skipped; 90 focused tests and full ruff pass. Required independent
code/security review found no blocking issues; Windows CI is the final merge gate. Activation remains off; 512 MiB is an
offline candidate, not an approved daily allocation. Source/economic gates and
prior attempt budgets are unchanged.

---

## Bybit reference capacity preflight - activation remains off (2026-09-27)

The September 25 synthetic preflight rejects enabling PR95 with the current
30-minute / 64 MiB settings. Conservative projections including HTTP/control
reserves: 121.12 MiB nominal (50 depth / 10 ticker messages per second), 379.59 MiB
stress (double rates and 4 KiB extra ticker payload). Short synthetic runs passed
both integrity validators; these are projections, not measured venue traffic or
a sustained G: I/O benchmark. Method, limits and lifecycle findings are recorded
in [the preflight note](docs/bybit_reference_preflight.md).

Keep the existing collector cadence and both evidence flags disabled. Next code
slice: bounded opt-in per-lane journal sizing and a disk-headroom preflight;
retain 64 MiB by default and test 512 MiB offline before any activation decision.
The 512 MiB cap envelope is 24 GiB/day at 48 runs, so raising a cap alone is not
permission to consume that storage. Terminal drain, writer-slot handoff and the
single-record queue limit remain explicit coverage constraints. No runner,
config, transfer, archive, holdout or economic-read changes were made.

---

## Bybit reference evidence - second offline slice (2026-09-24)

Owner authorized the next plant-reuse slice: public contract/funding references
and ticker messages on the existing BTC linear depth socket. Implemented behind
`reference_evidence: false` by default, requiring the optional session journal.
STANDARDS v15 / sidecar v2 preserves depth-only raw output, correlates the combined
subscription acknowledgement, and gives depth its own idle deadline. Bounded
HTTP helpers run off the market loop; finalization follows market sink closure.
Offline validation refuses incomplete reference coverage. Crossed funding still
lacks an exact settlement mark and cannot be called funding-complete.

Synthetic tests cover routing, depth silence despite ticker traffic, malformed
and missing references, funding boundaries, worker finalization and owned-helper
timeouts. Review identified premature worker exit and unbounded Decimal-to-int
expansion; both were fixed. Worker exit now drains only terminal finalizers, with
a bounded gap that must be considered before activation. No live
option, runner restart, standalone capture, outcome scan, holdout release or paid
dispatch is part of this change. After merge, the next step is a separately scoped
activation/capacity check on the existing lane; do not silently start a new trial.
The pre-existing incomplete standalone capture remains unadmitted.

Test-development deviation: after the HTTP helper changed from `run` to `Popen`,
one stale mock allowed a single fixed public funding-history request for epoch
0..1000 ms. Its output was not persisted or used as evidence. The reference test
module now denies real child processes by default; individual synthetic-process
fixtures must opt in explicitly.

---

## Bybit session evidence - offline implementation (2026-09-22)

Owner authorized the first implementation slice of the plant-reuse specification:
a disabled-by-default BTC linear depth session journal, explicit terminal evidence
and offline validation. It reuses the existing socket, persists acknowledgements
and connection boundaries, binds receipts to raw rows, and refuses incomplete
runs. Writer failures preserve normal market collection. STANDARDS v14 adds the
optional sidecar contract without changing existing replay/curation meaning.

Synthetic validation covers pre-ack data, reconnect/reanchor, cancellation,
missing/rejected ack, malformed frames, clock jumps, byte/queue caps, disk/close
failures, slow publication, raw/journal mutations, dispatch and offload inclusion.
Independent code/security review found error isolation, verifier trust and blocking
finalization defects; those were fixed with regression tests. No live option,
collector restart or new capture. Remaining slice: contemporaneous Bybit contract
and funding references, separately reviewed before activation. Strategy gates and
prior attempt budgets stay unchanged. Local full suite: 672 passed / 5 skipped;
26 journal tests passed after adding the final missing-anchor regression. Full
ruff and diff checks pass. Review also documented the OS rename deadline caveat
in STANDARDS 4.12; no content-integrity exception is granted.

Bounded pre-work operations check at 20:24-20:34 UTC: heartbeat running with 41
active jobs, G: approximately 288 GiB free; the latest cold offload moved 92 runs,
zero failures and zero stuck-unaccounted runs. Its warning status names legacy/
unconfigured or missing lanes, not an offload failure. The 8 MiB job-log tail
covers September 21 03:42 through September 22 20:34, contains no Errno 22, and
contains historical failures including worker-lock contention. Cumulative runner
counters show 21,951 successes and 240 errors; all tracked jobs last succeeded.
These checks do not certify lane completeness, quarantine ratios or a full weekly
health audit; the existing full-audit stamp below is deliberately unchanged.

---

## Documentation correction - live OI polling cadence (2026-09-22)

The live BTC/ETH/SOL OI lanes already have `poll_interval_seconds: 1`.
`docs/lanes.md` and STANDARDS 4.5 incorrectly still described 60-second polling;
corrected to the existing configuration, with receipt cadence distinguished
from the requested interval and from venue-value refresh frequency. No schema,
replay definition, configuration or collector change; no version bump or redeploy.

Read-only verification at 10:39 UTC: last 31 raw receipts per symbol, from runs
`20260922_102919` (BTC/SOL) and `20260922_103617` (ETH). Median spacing was
1.314/1.323/1.313 s for BTC/ETH/SOL, sampled maxima 4.314/3.945/3.558 s.
This small live sample is not a historical completeness or OI-value refresh audit.
The change date was not reconstructed; the previous 60-second documentation
must not be used to infer the actual historical polling configuration.

---

## Incident — a PowerShell process ate 230 GB; the runner's log wrapper is the suspect (2026-09-20)

From ~07:48Z on 2026-09-20 random plant jobs failed one at a time with
`[Errno 22] Invalid argument` opening `ops/job_runs.jsonl` (22 in 5.5 h), the runner
logged `failed to append job run record`, a `disk 51` paging error hit the C: pagefile
disk at 10:03 local, and the first runs after the 13:16Z redeploy died with
`MemoryError`. Windows' Resource-Exhaustion-Detector (System log 2004, 09:56 / 10:01 /
15:15 local) named the consumer: `powershell.exe` pid 16992 at 226-230 GB of virtual
memory; pagefile peak 101.9 GB on a 128 GB box. Not a disk fault (every volume
Healthy), not a collector defect.

**Attribution, honestly stated.** pid 16992 could not be identified post-mortem (no
process-creation auditing; the Task Scheduler operational log is empty from this
shell). Circumstantial case for the SYSTEM boot task's `run_ops_runner.ps1` host: it
was the only long-lived PowerShell on the box (alive since the 09-19 05:18 local boot,
~34 h), it died with its python child at the 15:16 local redeploy, and RAM went from
exhausted to 107 GB free at exactly that moment. Against: the identical redeploy
wrapper measured afterwards grows at only ~0.3 MB/min at ~60 log lines/min, which does
not extrapolate to 230 GB in 34 h, and the boot-era wrapper handled only ~2.8 MB of
runner output in those 34 h, so the runaway mechanism is unconfirmed. The redirect fix
removes the wrapper as a candidate and stops the measured leak; nothing more is
claimed. Both hosts ran the same `& python ... *>> runner.log` construct, which keeps a
PowerShell pipeline object per output line for the life of the runner.

**Fix (this section's PR):** both launch paths hand the append redirect to cmd.exe
(`cmd.exe --% /d /s /c "... >> "%PLANT_LOG%" 2>&1"`, paths as `%PLANT_*%` env vars,
UTF-8 output via PYTHONIOENCODING/PYTHONUTF8); PowerShell only waits and reads the exit
code (proven end to end, including a config path with an apostrophe and spaces). Each
wrapper now logs its own pid in the launch marker so the next 2004 event is attributed,
not inferred. The redeploy rotates the old mixed-encoding runner.log aside once. Pinned
by `tests/test_repo_hygiene.py`; rule added to CLAUDE.md. **Verification owed after the
redeploy:** the wrapper's private bytes flat over hours, no further `Errno 22` in
job_runs.jsonl. **Weekly audit watch item:** any Resource-Exhaustion-Detector 2004
event = incident; record the named pid against the wrapper pids in runner.log.

## Decision + build — ETH/SOL completeness build; the "no new lanes" directive superseded (PR #86, 2026-09-17/18)

**Owner decision 2026-09-17**, superseding the 2026-09-09 "stabilize this set; no new
lanes" directive: *"there is nothing to stabilize if nothing is complete."* Scope
approved: tiers 1-3 and 5 of the expansion list; tier 5 (Hyperliquid universe
positioning) is NOT in this build.

**The gap it closes.** The plant recorded the cause without the effect. ETH and SOL
liquidations and open interest have been collected since 2026-09-08 while all 14
market-data lanes were BTC, so the return response to an ETH liquidation was not
computable, nor dOI against return for two of three symbols. Liquidations trigger off
**mark price**, which existed for BTC only - the trigger variable for the ETH/SOL
liquidations already on disk did not exist.

**Built.** Lanes 34-35 (Binance ETH/SOL mark-index-funding, LIVE 2026-09-17 20:48Z) and
36-43 (ETH/SOL perp trades+depth on Bybit and OKX, configured, live at the next
redeploy). Each landed with its promoter, scorer, `quarantine-runs` job and
`archive-offload` entry in the same change; a completeness audit shows 37 promoters and
37 quarantine jobs with no gaps, and every new lane present in all four lists. Also
closed: `binance_perp_funding` was promoted but had NO scorer - the lane that minted 141
of the 2026-09-13 orphans was only ever scored at graceful segment close. It, the two
new funding lanes and the four liquidations lanes now have catch-up scorers.

**Capacity.** Cold tier moved G: -> `I:\market_archive_cold` (KNOWLEDGE-DEEP-A,
mirrored to J:) on 2026-09-17: runway ~9 days -> ~389 at the post-expansion rate, and
the archive is mirrored for the first time. Deep's own STORAGE-IDENTITY purpose line
covers datasets; CORE is excluded (compact text corpus, 50 GB cap, validation to
~2026-10-05). Deliberate deviation from that plan's "one model Deep" intake cap,
recorded rather than silent. **Runway is deferral, not retention** - the keep/expire
decision is still owed.

**Open.**
1. **I/O-ceiling re-test.** Eight new websocket lanes are the first real test since the
   2026-06-08 NVMe cut-over (D: could not keep up: Coinbase ~0.55 / Bybit ~1.0
   quarantine ratios). Baseline on 2026-09-17 was clean (no `high_quarantine_ratio`).
   Check per-lane quarantine ratio after the redeploy; back the lanes out if it moves.
2. **Curated completeness check** for lanes 34-43 before their grades stop being
   inherited guesses.
3. **Tier 5 BUILT 2026-09-19** (owner: "build") as `hyperliquid-universe-positions-snapshot`,
   STANDARDS 4.11. Scoping changed the design: the ladder study's hourly sweep already
   spends 720 of the venue's 1200 weight/min IP budget for ~55 min of every hour, so a
   second clearinghouseState poller from this host was ruled out (it would starve a
   preregistered study to duplicate its own readings). The lane INGESTS the sweep's
   Parquet verbatim, sha256-verified against the sweep manifest, hourly, idempotent,
   fails on a stale sweep, offloaded age_only to the cold tier (so mirrored). Dry-run
   against the live source archived all 97 sweeps (148 MB) with manifest match on every
   one. Caveats a reader must hold are in 4.11: derived rows not venue bytes, coverage
   83-95 % of OI, series ends with the study on 2027-03-31. Live at the next redeploy
   (concurrency 45 -> 46; live config staged after merge). OPEN owner decision: a raw
   clearinghouseState tee in the study's collector (~250 MB/day gz, study amendment A3)
   would turn this into a venue-bytes archive; not done.
4. `binance_options_chain`, `deribit_options` and the disabled/legacy lanes still have
   no catch-up scorer - snapshot-reference contract, decide separately.
5. **Curated Bybit BTC trades mix spot and perp.** `trades_replayable/source=bybit/
   instrument=BTCUSDT` receives both `bybit_trades` (spot) and `bybit_perp_trades`
   (linear perp): on 2026-09-18 2,583,145 perp + 762,498 spot rows in one partition,
   distinguishable only via `source_run_path`. Found 2026-09-19 by the readiness check.
   Fix = partition the Bybit perp lane under its own instrument (as `market_replayable`
   already does with `BTC-USDT-PERP`, and OKX with `-SWAP`), which is a layout change
   and therefore a STANDARDS_VERSION bump plus a one-off re-partition of the existing
   Bybit BTCUSDT history. Until then readers split on `source_run_path`. ETH/SOL are
   unaffected (no Bybit spot lane).

Items 1 and 2 CLOSED 2026-09-19 by the readiness check (see `docs/lanes.md`): all ten
lanes curated-complete at ratio 1.0000, zero quarantine, no `high_quarantine_ratio`
finding on any of the 26 market lanes after the eight-lane redeploy.

**Lesson from the same check - lane renames break downstream consumers silently.** The
2026-09-08 v11 split of `bybit_perp_liquidations` into per-symbol lanes left the
registered prospective study `mv-liquidation-prospective-2026` reading the retired shared
directory: Bybit contributed 0 events to its pooled series from 09-08 until 09-19, and
its hot-tier-only rebuild also dropped OKX rows once archive-offload moved a run to the
cold tier. Both repaired on the study side (its amendment A1, all archive tiers read,
non-regression guard). Plant-side rule going forward: **any lane rename, split or root
move is a breaking change for readers** - grep the registered study repos under
`G:/01-active/research/` for the old path in the same PR and say so in the PR body.

---

## Finding — undetected 12.5 h fapi outage on 2026-09-13 minted ~218 permanently unaccounted runs (PR #85, 2026-09-17)

**The outage.** `job_runs.jsonl` records 663 errors on 2026-09-13 against 17,757
successes, every one a `binance-futures-rest-worker` exiting 1 between 11:23Z and
23:57Z: 577 `URLError`, 657 `timed out`, 82 `TimeoutError`, representative tail
`urllib.error.URLError: <urlopen error [WinError 10054] An existing connection was
forcibly closed by the remote host>`. Binance fapi was resetting connections from this
host and every REST lane crash-looped — trades 238, depth 210, funding 141,
open-interest 24/23/23, options-chain 4. Consistent with the already-recorded fact that
Binance fstream delivers nothing here: the venue is network-hostile to this IP.

**Why it went unseen for four days.** A crashed worker leaves a run dir with `clean/`
`metrics/` `quarantine/` `raw/` but no `clean/events.jsonl`. The market scorers skipped
such runs, and a run with no `metrics/replay_summary.json` can be neither promoted nor
quarantined — so `archive-offload` reported them as `stuck_unaccounted` indefinitely.
That counter (111 -> 253 over the following hours) was the *only* trace the incident
left. Nothing alerts on collection stopping; the health surface showed the aged
side-effect days later, not the failure.

**Fixed in PR #85.** Eventless runs are now scored on every lane, not just text:
`_read_jsonl` tolerates a missing file, `_resolve_run_paths` accepts a run dir whose
events file never appeared (proved by its `clean/` subdir, so a mistyped lane root
still raises), `backfill_replay_summaries` defaults to `require_events=False`, and the
five market collector finalizers call their scorer unconditionally instead of writing
`summary_path = None`. Eventless runs score `replayable: false` / `no_events`, so
quarantine + offload accounting closes.

**Still open.**
1. **The ~218 existing orphans are older than every score job's `max_age_hours`**
   (6 h most trades lanes, 168 h binance_depth, 336 h OI), and both backfill loops
   `continue` past `started_at < cutoff`. Merging PR #85 will NOT clear them — a
   one-shot wide-window backfill is needed. The offload preserve-first backstop
   (`quarantine_unaccounted_after_days: 10`, `apply: true`) would close them around
   2026-09-23 on its own.
2. **Lanes with no `score-*` job are still not reached by the backfill tolerance at
   all** — `binance_perp_funding` (the lane that minted 141 of the orphans),
   `binance_perp_liquidations`, `deribit_options`, `binance_options_chain`. They are
   scored only as a side effect of their promote job. Add score jobs.
3. **No alert on collection stopping.** A guard on unscored-run *rate* would have
   fired on 2026-09-13 within the hour. The current signal is a counter that only
   moves once runs age past the offload threshold.
4. **Retry/backoff.** The REST worker retries HTTP 429 only (418 deliberately never);
   transient network errors fail the segment. Retrying them would have kept lanes alive
   through the blips inside the outage window.

---

## Finding — wallet lane audited against the chain: 12.4 % of cohort fills were missing; 39,852 backfilled from the node archive (PR #82 fix, PR #83 tool, 2026-09-14)

**The stall (fixed, PR #82).** The PR #42 capped-page paging advanced the high-water to
the page boundary but let the next poll re-enter at `boundary - overlap` (5 min). A
wallet with >= 2,000 fills inside one five-minute window therefore got the *same*
2,000-row page back on every poll: zero poll errors, ~2,000 duplicates per poll,
high-water frozen. Cohort wallet 9 (`0x1367df28c0681431b8a8f3d887576a1cad85560e`) sat
like that from 2026-08-25T00:47Z. Fix live at the 12:44:58Z segment (collector-side
code, no restart): the wallet paged 08-25 -> 09-07 at 2,000 fills per 60 s poll, 36
polls, 0 errors, uncapped by 13:25Z, high-water 2026-09-07T15:55Z (it stopped trading
on 09-07). **Correction to the earlier note:** the endpoint's documented 10,000-fill
window did NOT bind - the poller recovered wallet 9's whole 62k-fill window from the
API. Treat the documented limit as a risk, not as a fact in either direction.

**Owner decision 2026-09-14: backfill from the node archive** (S3 credits available;
the `node_fills_by_block` mirror is already on disk and current via the daily forward
update, so the egress cost was zero). PR #83 adds `backfill-wallet-flow-from-node`: a
node-archive completeness audit of the lane (dry-run) and an owner-gated backfill
that writes an ordinary lane run so the lane's own score/promote chain lands it.
Provenance: `raw_type="node_fills_by_block"`, `received_at` = backfill time (STANDARDS
4.7 "Backfill provenance"); receipt-time evaluations must exclude those rows.

**Audit (dry-run, all 10 wallets, target coins BTC/ETH/SOL since the prospective
boundary, dedup against hot raw + cold raw + curated; 2026-09-14 ~17:25Z, after the
poller had caught up):**

| Cohort wallet | Fills on chain | Durable in plant | Missing | Missing window / shape |
| --- | ---: | ---: | ---: | --- |
| 1 `0x939f9503...` | 771 | 54 | 717 | 08-21/22 (529), 09-10 (188) |
| 2 `0xe86b057f...` | 21,622 | 21,622 | 0 | complete |
| 3 `0x7717a7a2...` | 217,655 | 191,819 | 25,836 | 18 days; ~17k in 08-11..08-17 (the outage window recorded as "fully recovered" - it was not), 2,244 on 09-11 |
| 4 `0x091159a8...` | 14,847 | 2,112 | 12,735 | 08-25..09-07 on burst days, while its poller high-water kept advancing |
| 5 `0xa1830e8d...` | 70 | 70 | 0 | complete |
| 6 `0x8923cdff...` | 548 | 445 | 103 | one 30-min SOL burst 08-31 02:35-03:05 |
| 7 `0xfb941d23...` | 478 | 478 | 0 | complete |
| 8 `0x833b99b2...` | 3,553 | 3,553 | 0 | complete |
| 9 `0x1367df28...` | 62,985 | 62,524 | 461 | 08-10 00:57-01:27 (the outage); the 08-25 stall window was closed by the fixed poller itself |
| 10 `0x15a4f009...` | 0 | 0 | 0 | no target-coin fills |
| **Total** | **322,529** | **282,677** | **39,852 (12.4 %)** | |

A hot-only scan first reported 280k "missing": this lane's runs are offloaded after
~4 days, so completeness must be measured against hot + cold + curated. Wallets 3 and
4 lost fills while their pollers kept advancing - a loss path distinct from the stall
and NOT explained (hypothesis, unverified: a `boundary - overlap` re-entry that lands
inside the endpoint's retention window skips to the oldest retained fill). Do not
theorise; the audit measures it - re-run the dry-run after any burst day.

**Backfill applied 2026-09-14 17:31Z:** 5 runs `20260914_173129 .. 20260914_173133`
(wallets 1, 3, 4, 6, 9), 39,852 rows, all `replayable`, promoted by the live
`promote-hyperliquid-wallet-flow` job; the follow-up dry-run reports 0 missing. Recipe
(dry-run; add `--apply` only on an owner OK):

```
python -m crypto_collector.cli backfill-wallet-flow-from-node \
  --node-root G:\03-reference-data\hyperliquid_node\node_fills_by_block \
  --cohort-path G:\market_archive\ops\hyperliquid_wallet_flow_cohort.json \
  --source-root G:\market_archive\raw\market\hyperliquid_wallet_flow \
  --cold-root D:\market_archive_cold\raw\market \
  --curated-root G:\market_archive\curated\research\trades_replayable
```

The last full ops-audit stamp below is not refreshed by this work (health spot-check
2026-09-14: 17,710 / 18,327 job runs OK in 24 h; the 611 failures are the long-standing
`binance-futures-rest-depth` DNS/TLS flaps, present since June).

## Finding — Binance fstream delivers no data from this host (2026-08-25)

fstream.binance.com accepts websocket connections and acks SUBSCRIBE, then
delivers no data frames at all: `btcusdt@aggTrade` + `!forceOrder@arr` on one
socket for 90 s produced zero frames, and ~24 h on the liquidation stream alone
produced zero. **A subscribe-ack is not evidence a Binance stream works from
here.** This is the same jurisdiction block that motivated the REST perp lane,
now measured at the data layer. Consequence: with REST `allForceOrders`
discontinued, Binance liquidations are currently uncollectable from this host;
the `binance-liquidations-worker` lane is correct code but ships disabled.
Bybit and OKX liquidation lanes are unaffected (both live-verified).

## Finding — Binance OI history backfilled from Vision daily zips (2026-08-27)

The open-interest lane's premise (PR #47: Binance API serves ~30 days of OI
history, older days are permanent loss) has a lossless complement:
`data.binance.vision/data/futures/um/daily/metrics/<SYMBOL>/` publishes daily
zips of 5-minute OI + long/short-ratio snapshots (BTCUSDT from 2020-09-01;
ETHUSDT/SOLUSDT from 2021-12-01). Owner-approved backfill landed 2026-08-27 at
`G:\03-reference-data\binance_futures_metrics\` — **outside the plant tree**,
~130 MB: raw zips (size-verified, archive of record) plus per-symbol zstd
parquet, gapless through 2026-08-26. Re-running its `backfill_metrics.py`
extends coverage (Vision trails ~1 day); the live lane remains the only
sub-daily-latency OI source. Source quirk recorded there: 2020-09→2021-05 zips
duplicate every row byte-identically; parquet layer drops exact dupes only.
This closes the "backfill OI metrics (BTC/ETH/SOL 2020→now) or defer?"
question orphaned when its RC session died on 2026-08-26.

## Open item — offload drain rate is the SSD bottleneck (noted 2026-08-24)

**Owner directive: G: (ADATA SSD) stays the live write buffer.** Collection
lanes need fast writes, so the fix for a filling SSD is to drain it faster, not
to move live roots onto bulk disk. This item is about drain rate only.

**Measured 2026-08-24:** G: at 97%, 76 GB free, having dropped ~18 GB in a day.
`archive-offload-cold` reports `eligible_count: 200` against `limit: 200` -
i.e. it is hitting its per-invocation cap every run, so the true backlog is
unknown and the drain is throttled rather than keeping up.

Levers, cheapest first:

1. **`min_age_days: 10` -> 3-5.** The dominant lever. Raw runs sit on the SSD
   for ten days before becoming eligible, but promotion to curated happens
   within minutes; the ten days only buys a replay-verification window. Halving
   it roughly halves steady-state SSD occupancy.
2. **`limit: 200` -> higher** (or shorten `interval_seconds` from 3600). While
   eligible == limit the queue is capped, so raising this is what actually
   converts eligibility into moved bytes. Raise and re-read `moved_count` /
   `moved_bytes` in the report rather than assuming.
3. **`cleanup` `raw_days: 14`** trails offload; it can come down once (1) lands.

Verify with `moved_bytes` in `ops/offload_report_latest.json`, not by eyeballing
free space - other things write to G: too.

**Separately (not an offload matter):** `G:/03-reference-data/hyperliquid_node`
is ~147 GB of STATIC research corpus on the SSD. It is not a write buffer, is
outside the plant tree, and is invisible to `archive-offload`. K: has ~4 TB free.
Moving it is the single biggest one-off reclaim available and does not conflict
with the SSD-as-buffer directive.

**Blocking risk:** at the current rate G: fills within days, and a full SSD
stops the plant writing - including the two new liquidation lanes.


## Current state (2026-08-17)

**23 enabled collector lanes** across Binance (spot USDT + USDC, USDT-M perp via
REST), Coinbase, Kraken, Bybit (spot + linear perp), MEXC, OKX (spot + linear
perp), Hyperliquid (frozen-wallet BTC/ETH/SOL perp fills), plus the RSS text lane.
All other market lanes remain BTC. **Kalshi
crypto-binary collection is TURNED OFF as of
2026-06-17** (both Kalshi jobs `enabled:false`; it was the G:-full root cause —
see `docs/HISTORY.md` 2026-06-17 + Decision queue). Full quarantine → promote
curation chain per lane, hourly score catch-up self-heal, research manifest,
cleanup retention, and cold-tier archive offload. The main live runner remains a
SYSTEM task using its startup copy of `ops.live.local.json`. **Hyperliquid: the
08-10 → 08-17 gap is fully recovered and curated** (2026-08-17, owner-directed):
after PR #42 merged, a bounded user-level catch-up run (60 s segments, 5 s poll
interval, live roots) refetched 10,663 backlog fills with zero poll errors —
exercising the new capped-response paging live — and dropped to the ~6-fill
live trickle, i.e. fully caught up to 13:33Z. The 08-10 torn run's 3,290
already-collected rows plus both 08-09 bridge runs were rescued by re-scoring,
and all 7 lane runs promoted: **16,874 rows now in
`curated/research/trades_replayable/source=hyperliquid`** (BTC/ETH/SOL), 0
failures. Scoring needed a lane-correct verdict — the generic stream scorer's
GLOBAL timestamp monotonicity fails any multi-wallet catch-up run (wallets sit
at different window depths), which post-restart would have sent the lane into a
quarantine → refetch loop. `replay_wallet_flow_run` (per-wallet ordering,
resume-window skew default, STANDARDS **v9**) is on
`codex/wallet-flow-scorer-v9` awaiting review/merge; the live score job now
selects it via `wallet_flow: true`. **Continuous collection still resumes only
at the elevated restart or reboot** (the SYSTEM runner runs its pre-08-09
startup config; on-disk config + concurrency bump are ready — and the restart
is no longer data-urgent, the gap being closed as of today). The 2026-08-01
preserve-first aged-run backstop is **merged** (PR #41, `b312657`) but awaits
the same restart.

---

## Dated operational checks

| Due | Check |
| --- | --- |
| ~~2026-06-18~~ DONE 06-22 | Offload-index spot-check **PASSED**: 4509 index rows == cold run-dirs 1:1 on every lane, 0 duplicates/malformed, 0 unindexed pile-up, 0 missing cold copies, 0 sampled file-count mismatches, 0 indexed runs still hot. Offload live (newest `moved_at` 2026-06-22T09:53Z). Dry-run also flags **16 `stuck_unaccounted_runs`** (raw from 06-09..06-11 never promoted: 8 `binance_perp_funding` + 8 trade/depth) — designed safety surface, but a real promotion gap to investigate. *(Re-measured 2026-07-04: the true cohort is **14,211** — the 06-16..06-23 crash-loop debris had not yet crossed the 10-day offload fence when this check ran. See the 07-04 audit stamp + Decision queue.)* |
| ~~2026-07-15~~ DONE 07-16 | **The 07-05 orphan wave crossed the offload fence as predicted**: `stuck_unaccounted=17,519` (forecast ~17.5k), `failed=0`. Health's sole finding is the expected `offload_stuck_above_baseline:17519`; the queued cleanup/backstop decision remains open. |
| ~~2026-06-19~~ DONE 06-24 | The 06-17 `robocopy /MINAGE:3` move never finished (~88% of partitions still on G:), leaving G: at **3.9 GB free**. First retry (06-22) was killed by the Bash tool's 10-min timeout after freeing ~57 GB. Relaunched **detached via `Start-Process`** (pid 48444) so it survives session/tool teardown -> **COMPLETED 2026-06-24 16:19, FAILED: 0** (45.29 M files / 555 GB moved G:->`D:\market_archive_cold`). **G: now 489 GB free.** D: holds 113,407 normalized partitions (full set). 1 partition / 2 parquet files remain on G: -- robocopy *skipped* them (already byte-present on D: from the 06-17 partial), so redundant not stranded; immaterial (489 GB free). Lesson: long-running moves must be detached, never run inside a Bash call (10-min cap). |
| ~~2026-07-26~~ DONE 08-01 | **Text raw offload wired for the next restart.** `archive-offload-text` is enabled in `ops.live.local.json` with the indexed promotion/quarantine gate, preserve-first aged-run backstop, byte-verified cold move, and `write_report:false` so it cannot replace the market health report. It remains inert until the guarded elevated runner restart. |
| ~~2026-11-17~~ DONE LATE 12-18 | Weekly ops audit, 31 days overdue; record under **Last ops audit** below. |
| ~~2026-12-25~~ DONE 12-25 | Weekly ops audit, done as the full review above. `archive-offload-cold`: last error 2026-12-19, every pass since succeeded (`failed=0`). G: 565 GB free (27.6 %), so the ~2027-01-05 red-line date no longer holds. Last 24 h: 14,830 success / 70 error, 69 of them on the Binance fapi/eapi REST jobs. |
| 2027-01-01 | Next weekly ops audit, with the one-week check of the 2026-12-25 fix (table at the top). |
| 2027-01-02 | Check the prediction in "Fix - low disk priority": process starts over 20 s, common pauses over 5 s, slowest quarantine jobs. |

**Last ops audit:** 2026-12-25, read-only, 01:14-11:26 UTC, done as a full review (top
entry of this file). Live checkout `f3a5c80` == `origin/main`, clean; runner pid 69024
since 2026-12-19 21:31:39 UTC. All 47 lanes ran every day since 12-18. Last 24 h: 14,830
success / 70 error (99.53 %), 69 of them Binance fapi/eapi REST jobs.
`archive-offload-cold` has succeeded on every pass since 12-20. Free: G: 565 GB, I:
4,542 GB, J: 5,076 GB (I: was 7,510 GB on 12-18; another job is building archive packs
there, its share was not measured, so the ~2027-04-01 full date needs a new estimate).
Permanent loss in the window: Binance BTCUSDT trades 12-24 (9.1 % never captured, late
delivery over the link) and 12-25 01:43-02:45 (`docs/lanes.md`).

**Audit before that:** 2026-12-18, read-only, 20:39-21:05 UTC (one auditor per subsystem;
the overdue Nov17 audit, done 31 days late). Runner pid 56456 since the **owner restart
2026-12-10 11:56:24 UTC**, which deployed one config change not recorded here before:
`archive-offload-cold` `min_age_days` 4 -> 1 (live file only; the `.bak-20261208-owner-age1`
backup is byte-identical to the age-4 one). Live checkout `b1af943` == `origin/main`,
clean. Health `warn`, sole finding `job_error:archive-offload-cold`; heartbeat ~1 s;
166 jobs, 43 managed workers fresh. **Jobs:** since the restart 157,419 success / 206
error (99.869 %; 99.926 % without the offload job); last 24 h 19,133 / 28 (99.854 %;
99.974 % without it) vs the 11-10 baseline 19,029 / 12 (99.937 %). 107 of the 116
non-offload errors are the eight Binance fapi REST lanes (RemoteDisconnected, 10054,
SSL EOF), baseline level. Since the 11-10 audit: 715,426 / 49,879 (93.48 %), 45,742 of
the errors on 11-16.

**The 2026-12-08 "retention wipe 09-14..12-06" claim is a FALSE ALARM (verified).** For
2026-09-14..12-06: 47 active lanes, 3,843 active lane-days, 0 without runs; 193,248 run
dirs on the I: cold tier and the same 193,248 on the J: mirror (+105 never-offloaded
leaderboard runs on G:); the I: index (214,758 rows) matches the run dirs on disk 1:1;
seeded sample of 180 runs matches the index on I: and J:. It was raised by a reader
that knows only the old cold root `D:\market_archive_cold` (newest runs 2026-09-13,
index last `moved_at` 2026-09-17T19:39Z): the cold root moved D: -> I: on 2026-09-17,
and this repo's docs still named D: (corrected in this PR). Only `cleanup` with
`apply: true` can delete hot raw without a cold copy; it is `apply: false`.

**Open finding: `archive-offload-cold` errors on every hourly pass since 2026-12-15
00:23 UTC** (89 consecutive to 12-18 20:23; still `error` at 2026-12-19 14:08, counter
107 error / 101 success since the restart). `bybit_perp_liquidations_solusdt/20261214_001842`
was copied at age 24.08 h while its day-run was still open (it closed 00:30:32): the
index row says moved (3 files, 543,430 B), the cold copy (also on J:) is a strict prefix
missing 1 event, 1 raw message and `metrics/summary.jsonl`; the complete hot copy
(4 files, 544,396 B) is kept and every pass reports `cold_target_mismatch`. The other
94-103 runs per pass still move. First hit 12-13 00:28 on run `20261212_000601`
self-healed (resumed delete 01:30). Root cause (verified in code): eligibility is the
run-dir start time vs `min_age_days` only (`offload.py` 302-305); the liquidation lanes
are `age_only` 24 h day-runs that rotate on the first event after midnight, so at 1 day
an open run qualifies; at 4 days it could not. Why the hot delete failed (open files
in the live worker) is inferred, not verified. Code fix: separate PR (branch
`claude/offload-skip-open-runs`). Until then the steady error hides any new failed move.

**Open finding: Hyperliquid wallet-flow re-emits old fills after offload (verified).**
The per-segment start-up scan rebuilds dedup and high-water from hot runs only; once a
wallet's last target fill leaves the hot tier the poller restarts at the 2026-08-09
floor. Curated wallet-flow (`instrument=BTC|ETH|SOL`): 1,785,525 rows, 899,004 distinct
trade_ids = **49.7 % duplicate rows**. Pre-dates 12-10 (about a 4-day cycle), daily since
the 1-day gate (40-58 k repeat rows/day). Fix: separate PR (branch
`claude/wallet-flow-reemit`); curated dedup repair is owner-gated; readers must
dedupe on `trade_id` meanwhile.

**Outages since 11-10 (verified from job_runs, runner.log and the System log; listed
per lane in `docs/lanes.md`):** unrecorded **2026-11-16 18:30 -> 11-17 00:55 UTC**,
6.0-6.4 h on every collector lane: the base Python 3.12 runtime lost its standard
library (`No module named 'encodings'`), 45,691 failed job runs with the heartbeat still
`running`, then a Python 3.13 installer rebooted the box at 21:01 and the runner could
not start until 00:55 (the installer as cause of the breakage is inferred). Shorter:
reboots 11-12 (BSOD 0x133 15:59, then planned shutdown + update restarts 22:26-23:00,
~34 min), 11-13 (5.7 min), 11-22 (three upgrade restarts, ~20 min down); box-wide DNS
11-20 (~20 min) and 11-28 (~40 min); **12-11** stall episodes 12:24-13:41 and
20:18-23:53 (91 trades runs quarantined for clock skew, Binance spot depth 113-118 min
without events), cause unknown. Last OS boot 2026-11-22 18:34.

**Lanes:** 47 of 47 fresh, promotion backlog 0 on all 39 promoted lanes, 0 unscored runs
older than 6 h. `okx_perp_liquidations` 7-day quarantine ratio **0.234, above the 0.20
threshold** (14 d: 39.3 % of detail rows late, BTC-USDT-SWAP 54.0 %; rows kept in
quarantine). Binance spot BTCUSDT: **915,664 trade ids missing** in 14 d (1.18 %, 43 runs
kept out of curated). Deribit snapshots 281-285/day vs 288 (structural, ~305 s period)
plus 7 empty on 12-15 (HTTP 503). OI clean since v20: 14 d 845,770 / 850,551 / 850,295
clean events BTC/ETH/SOL, 0 quarantined; the 09-22..11-11 curated hole is unchanged.

**Disk (verified, decimal GB):** G: 277.05 GB free at 20:56 (258.6 GiB re-read
2026-12-19 14:20). The hot tier is already one day, so **that lever is spent**; the
persistent burn is ~6.4 GB/day (curated ~4.0): below the 8 % red line about
**2027-01-05**, full about **2027-01-31** (12-24 / 01-19 if the 12-03..05 spike repeats).
I:/J: 7,509.56 / 7,511.88 GB free: full about **2027-04-01** at the 30-day 72.5 GB/day
(range 2027-03-19..04-15); the 09-17 estimate was 389 days. Raw ingest 63.7 GB/day last
week vs 53.7 in the 11-10 week (+19 %), 125-139 on 12-03..05. Mirror: SHA-256 verify
last ran 2026-09-19; legacy D: raw (2.727 TB, 06-08..09-13) has no second copy.

**Tests:** `main` has failed one test by date alone since 2026-11-23 (wallet-flow CLI
text-output test: a fixed 2026-08-25 fixture fill against the wall clock under the
90-day skew gate); last CI run 2026-11-15, green. Fixed in this audit's PR (explicit
gates in the test, production unchanged). Also: 42 corrupt 186-byte June funding parquet
files still present; the live scheduled task has a 15-minute repetition trigger that
`install_startup_task.ps1` does not create. No restart, config change, deletion or write
outside scratch. Next weekly audit **2026-12-25**.

**Previous ops audit:** 2026-11-10, read-only around 17:09-17:12 UTC. Built-in health
`ok`, no findings, 166 jobs, 43 fresh managed workers; G: 590.6 GiB free. Last 24 h:
19,029 success / 12 errors (99.937%); affected Binance and Deribit jobs subsequently
succeeded. Since Nov2 restart metadata: 1,000 errors, including 884 on Nov8,
predominantly network handshake/read timeouts; historical lost intervals not yet
quantified. Offload: 101 moved / 0 failed / 0 stuck; 12 cold receipt samples match
file counts. Mirror reports 537,074/537,074 files, exit 3, zero count delta.

**Open finding: OI curation is not healthy despite live collection.** BTC/ETH/SOL
each have 341-345 seven-day `non_monotonic_event_time` run rejections. Positive
promotion intake since Nov3 is only 196/257/250 rows; latest promotions Nov8-9.
Fresh raw runs have approximately 1,100-1,200 clean events. Next: diagnose the
replay timestamp rejection and propose a tested fix; preserve raw order/clocks,
no unreviewed gate relaxation or history repair. Curated OI is not complete.

SQD catch-up and later scheduled run succeeded; independent footer check found
1,091 readable nonempty hour files, zero missing, Sep26 04Z to Nov10 15Z exclusive.
The Nov5-6 hourly-file hole is filled; this is not per-block completeness proof.
Liquidation tags and misc_events remain unavailable from that source. Detailed
local evidence is in the Second Brain `04 - Logs/plant-audit-20261110/REPORT.md`.
No plant restart, source mutation or protected research read. Next weekly audit
Nov17 (DONE LATE 2026-12-18, 31 days overdue); OI diagnosis before discretionary
factory expansion (done: v20, deployed 2026-11-12).

**Previous ops audit:** 2026-10-24 - read-only except the live-checkout pull, ~15:30-16:30 UTC.
Health: runner `running`, heartbeat fresh, 166 jobs; 24 h 19,372 success / 3 error
(99.98 %): one each `binance-futures-rest-depth` and `binance-sol-funding` subprocess
exits (fapi, self-recovered) and one `archive-offload-cold` run with 2 failed moves (next
runs clean; latest offload 104 moved, 0 failed, `stuck_unaccounted=0`, warnings only the
usual unconfigured/missing legacy lanes). Every segment lane's newest run < 1 h old; after the pull 466 job runs to 16:18 UTC, 0 errors, no lane stale;
liquidation day-runs 15 h (expected). Hot raw oldest files 10-20 on every lane, so the
4-day offload gate is draining. Quarantine 7 d: OI lanes ~340 each, text_rss 132, trades
lanes <= 26. **Outages since 10-08 (job_runs gaps > 5 min): one, 2026-10-21 01:40-01:54
UTC (~14 min)** - bugcheck 0x7E (SYSTEM_THREAD_EXCEPTION_NOT_HANDLED, c0000005, minidump
`C:/Windows/Minidump/102126-74906-01.dmp`, admin-only, module not yet identified) followed
by three TrustedInstaller update restarts; the SYSTEM task brought the runner back
(pid 11512, lock 01:54:35 UTC) with no intervention. Two 0x133 bugchecks on 10-13 (known
GPU/nvlddmkm pattern) left no gap > 5 min. **Deployed: PR #104 + #105** (merged 10-13,
live checkout was still on `bb3f03b`): suite on `origin/main` 899 passed / 5 skipped, the
new loader reads `ops.live.local.json` as 166 jobs, then `git pull --ff-only` to
`1ceb6ff`. Both ship disabled; the runner-script change (`bybit-linear-universe-snapshot`
in the non-pool list) takes effect at the next restart. No restart, config change,
transfer or deletion.

**G: headroom finding:** 144 GiB free (264.0 on 10-08), -120 GiB in 16 days. Decomposed
(creation-time scan, junction `G:/market_archive` -> `G:/03-reference-data/market_archive`
counted once): persistent growth ~75 GiB = curated research tree +44 GiB (~2.75 GiB/day,
254 GiB total, never offloaded) + project folders ~30 GiB; transient ~45-55 GiB = the
4-day hot window now holds high-volume days (~176 GiB) where on 10-08 it held the
outage-thin 10-04..10-07 (~119 GiB on cold). Daily ingest is flat (cold tier 09-20..10-20:
19-57 GiB/day, mean ~40; per-lane drift <= +0.6 GiB/day, plus the new HL WS trades lanes
~0.5). At ~4.7 GiB/day persistent and a hot window that can swing +-50 GiB, G: crosses the
100 GiB evidence floor within days on a heavy week and fills around late November. Core
lanes have no free-space floor (the v16 guard covers optional evidence only). Options in
the Decision queue.

**Previous ops audit:** 2026-10-08 - read-only, 10:35-11:00 UTC. Health: `status=ok`, findings
none, heartbeat 4 s; 166 jobs, none stale, no partition stale, none long-running; poll lanes
(universe positions, options chain, Deribit) fresh. Runner pid 9664 up since 2026-10-07
13:38 UTC (after the 13 h 36 m outage); since then 17,017 success / 24 error (99.86 %).
43 managed workers, 42 running + text-rss between batches, no findings, no pid missing;
28 report quarantine, max 0.016 % (coinbase trades). G: 264.0 GiB free (268.2 on 10-06).
Offload: 87 moved, 0 failed, `stuck_unaccounted=0`, warnings only the usual
unconfigured/missing legacy lanes. Cold mirror I:->J: hourly, last run 09:52 UTC
canonical=mirror=194,600 files, delta 0. `deribit-options-tape` task last result 0.
**Binance fapi REST errors recurred (10-05 finding):** all 24 errors since restart are the
eight fapi REST lanes, `URLError SSL UNEXPECTED_EOF_WHILE_READING` (upstream TLS drop),
self-recovering. Outage windows (first error to next success) from job_runs: 10-05
20:15 ~9 min on all 8 lanes; 10-07 20:05 ~1 min (sol OI 11 min from 19:55); 10-08
02:00/04:18/07:31 single runs, 5-16 s. Loss: the aggTrades lane resumes from the
durable fromId high-water, so no trades lost; depth/funding/OI are snapshots and lose
only those minutes. Not a plant bug; watch for a longer burst. **Wallet-flow TWAP
(PR #100) since 10-06:** 58 segments, twap_error 0, twap_deferred 0,
twap_window_gap 1 (10-07, the first segment after the outage restart - expected),
6,461 TWAP fills emitted; capped_response 12 / incomplete_poll 11 over 3 days (9/8 on
10-07) - small, but a capped response can hide fills, keep counting. Wallet-flow
segment gaps match the known outages (10-06 14:21-16:00 and 10-06 23:32-10-07
13:38 UTC). No restart, config, transfer or deletion.

**Previous ops audit:** 2026-10-06 - read-only, before adding the Hyperliquid WS trades
lanes. Health 13:13 UTC: `status=ok`, findings none, heartbeat age 4.9 s; poll lanes
(universe positions, options chain, Deribit) all fresh. 24 h: 15,561 success / 212
error (98.7 %); 208 of the errors are one burst at 2026-10-05 20:xx UTC on the eight
Binance fapi REST lanes (exceptions raised from the REST poll in `rest_poll`), plus
4 scattered single errors; no lane is stale now. Offload: 89 moved, 0 failed,
`stuck_unaccounted=0`; warnings only `unconfigured_lane` (leaderboard, limitless,
`hyperliquid_retro_fills`) and `missing_lane_dir` (legacy kalshi/coinbase-usdc). Disk:
G: 268.2 GiB free (291.4 on 09-27, ~2.4 GiB/day), D: 487.9, I: 15,100.6. The 10-05
fapi burst is worth a look if it recurs (an undetected fapi outage minted orphans on
09-13); not investigated further here.

**Previous ops audit:** 2026-10-04 - read-only health at 18:23 UTC: status ok,
heartbeat 2.9 seconds old, 154 jobs, 205,863 cumulative successes / 989 errors
(99.52% success). No job or normalized partition flagged stale. One job's last
completed status is error (Bybit BTC liquidations, 01:12 UTC), while its current
long-running worker is fresh; this is not a claim that every last run succeeded.
Forty managed worker rows, 27 with quarantine metrics, maximum 0.0262 percent.
G: 261.46 GiB free. Latest offload (18:10 UTC): 88 moved, zero failures and zero
stuck-unaccounted; warning findings name legacy/unconfigured or missing lanes.
Both optional evidence flags remain absent/disabled in live config. This is an
operational freshness audit, not node-archive wallet completeness, a cold-index
filesystem census or research admission. No restart/config/Robocopy intervention.

**Previous ops audit:** 2026-09-27 — operational baseline refreshed read-only before
budget work. Health at 21:15 UTC: `ok`, no findings, heartbeat age 2.7 s; 154 jobs
all latest-success and none stale. Runner-since-start counters: 74,979 success /
83 error (99.89% success). Forty managed worker rows: 27 have quarantine metrics,
maximum 0.061%; 13 do not supply that metric, so their ratios remain unknown.
No current maintenance/worker health findings. G: 291.4 GiB free, D: 287.5 GiB,
I: 15,567.9 GiB. Latest offload: 87 moved, zero failed/unaccounted; warnings concern
unconfigured or missing legacy lanes. Its 64 KiB index tail parses to 223 unique
cold paths; the latest three cold directories exist and hot sources are absent.
No recursive size walk, archive-content read, restart, reconfiguration or transfer
change. The known per-wallet silent-stall and restart lock-race questions remain;
node-archive wallet completeness was not re-audited by this operational baseline.

**Previous ops audit:** 2026-09-23 — **runner healthy on every lane; the 09-20 memory fix
holds; one NEW data finding: a 4-day per-wallet stall on the wallet-flow lane.** Box
rebooted twice 2026-09-21 ~16:20Z (Windows Update, `TrustedInstaller` planned restart, no
bugcheck; last crash still 09-11). Runner came back from the SYSTEM task; wrapper
powershell pid 3480 at 70 MB private after ~30 h (the 09-20 construct grew to 230 GB
virtual), `runner.log` written again (item 17 closed), 0 Resource-Exhaustion 2004 events
since the fix. `[Errno 22]` only on 09-20 (22 rows, pre-fix), 0 since; `MemoryError` 2,
09-20 only. 24 h: 18,674 success / 3 error (99.98 %). Error bursts since 09-15 are both
short: 09-19 03:18-03:25Z (3 lanes, `standalone worker already active` lock race) and
09-21 15:49Z + 16:23-16:30Z (reboots, same lock race after boot) - about 7 min lost on
those lanes per restart. Health `status=ok`, findings none; offload 22:48Z pass 87 moved /
0 failed / `stuck_unaccounted=0`. Poll lanes: Deribit 2,195 and Binance chain 745 runs
since 09-15, largest gaps 97 / 110 min both on 09-20 during the memory incident; tier 5
universe-positions 23-24/day, first cold offload landed on I: (1 run). Cascade tasks
`hl-forward-update` 06:00 and `mv-liq-daily-update` 06:30 both ran 09-22, result 0.
Deribit trade tape: 106 hourly runs since 09-15, max gap 1.4 h. I/O ceiling re-test
(open item 1): no `high_quarantine_ratio` with lanes 36-43 live. **Disk:** G: 290 GB
free (410 on 09-15): the drop is the hot raw tier filling to its new steady state
(206 GB, every lane's oldest run 09-18 = the 4-day fence) after the expansion lanes went
live, plus curated ~2.4 GB/day and `limitless_books` (31.7 GB, <1 GB/day, not in any
offload list). Steady-state G: burn ~3 GB/day, runway ~3 months. D: 287 GB free (361 on
09-15) - plant cold tier left D: on 09-17, so this is mostly non-plant writes. I:/J:
15.8 TB free. **Wallet-flow node audit** (dry-run, `--start 2026-09-15`, cold root I:,
rechecked against D:): 8 of 10 wallets complete; wallet 4 `0x091159a8...` missing
2,062 fills 09-15 22:19Z -> 09-19 20:00Z (2,055 writable), wallet 1 `0x939f9503...`
missing 340 fills 09-15 13:42-15:42Z (276 writable, 64 inside the poller window).
Wallet-flow runs exist ~48/day throughout, so this is a per-wallet stall, not an outage.
Repair = the same command with `--apply` - **owner decision**, queued.

**Previous ops audit:** 2026-09-15 — **runner healthy; every configured lane
capturing and fresh; the PR #82 wallet-flow fix verified live; no new defect.**
Runner `market-data-plant` up since the 09-10 15:06 local redeploy, heartbeat
age 2 s, 112 jobs / 31 pooled, run_count 59,139. 24 h: 17,818 success / 27
error (99.85 %); all 27 are collector-subprocess exits on
`binance-futures-rest-{trades,depth,funding}` (21), the three OI lanes (4) and
two Binance depth lanes (2) — the fapi DNS/TLS flap present since June; every
lane's latest status is success. Newest raw run <= 30 min on all 30 segment
lanes; the four liquidation day-runs started 00:00Z (23 h old by design);
leaderboard daily on cadence (16:21Z); options lanes on cadence (Binance chain
346 / Deribit 1,034 hot runs). Curated `market_replayable` newest file 0.2 h.
Health `status=warn`, sole finding `offload_stuck_above_baseline:11` (7
`binance_perp_funding` restart partials 09-05..09-10, 3 legacy
`binance_perp_open_interest` 09-04..09-06, 1 `hyperliquid_wallet_flow` 09-05;
the 10-day backstop classified 1 this pass); offload 22:15Z pass 67 moved / 0
failed. Quarantine intake 7 d: `binance_perp_open_interest` 323 (legacy
shared-dir runs quarantined by the 09-08 per-symbol fix), text_rss 141
`no_events` (by design), kraken 16 / coinbase 14 `trade_id_gaps`,
binance_perp_trades 10, others <= 4. **Wallet-flow lane:** all 10 cohort
wallets `last_poll_status=response_uncapped`; wallet 9 `0x1367df28...` uncapped
with a resume floor set, i.e. PR #82 behaves as designed; the #83 node-archive
dry-run read 0 missing on 09-14. Disk: G: 410 GB free, D: 361 GB (D: fell
830 -> 361 GB since 09-08: the 229 GB normalized move plus owner activity;
plant cold tier grows ~2.4 GB/day, not urgent). `main 4343f49`: 642 tests pass
(the suite still writes `raw/market/mock/` run dirs, open item 16).
**Findings:** none new. Carried: item 12 (`heartbeat_history.jsonl` growth),
item 17 (`runner.log` not written); add the wallet-flow node-audit dry-run
(`backfill-wallet-flow-from-node` with `--cold-root`/`--curated-root`) to this
ritual from the next audit on.

**Previous ops audit:** 2026-09-07 — **every lane capturing and fresh; health
`status=error` is entirely the two 09-02 defects still waiting on PR #54 + a
redeploy; one NEW dataset-wide finding: roughly a third of curated runs are
truncated because the hourly scorers score the live segment.** Runner pid 31808
up since 2026-09-02 16:03Z (100 jobs / 32 pooled, heartbeat 4 s). 45,490 job
results since the restart: 45,230 success / 260 error (99.43 %). Newest raw run
≤ 28 min on all 33 hot lanes; promotions within minutes on all 22 indexed
lanes; options lanes on cadence (470 Binance chain / 1,396 Deribit snapshots
since the restart); leaderboard daily 5/5. Quarantine intake 7 d: kraken 24 and
coinbase 14 `trade_id_gaps` (4–7 % of runs), binance ≤ 2, text_rss 142
`no_events` (by design). G: 172 GB free (−22 GB since 09-02), D: 908 GB; hot
raw 131 GB, ops root 7 GB. Offload 13:38Z pass: 66 runs / 2.07 GB, 0 failed,
eligible == moved (the 1000 cap no longer binds); `stuck_unaccounted=3`
(funding 08-30 + 09-01, perp-depth 08-30 restart partials; the 10-day backstop
will classify them). `main a35deac`: 556 tests pass, ruff clean. **Findings:**
(1) **NEW — truncated promotions on every scored lane, since at least June.**
The hourly `backfill-*` score jobs (`max_age_hours: 6`, no minimum age) land
every ~77 min on the single maintenance slot and score whichever 1800 s segment
is still being written; the 5-min promoter then indexes the partial rows, and
the collector's own close-of-segment summary is never re-read because the
promotion index already holds the run. Measured as promoted_rows vs raw
`clean/` rows: since 09-03, 58–71 of ~190 promoted runs per trades lane carry
< 98 % of their rows (e.g. `binance_perp_trades/20260903_134004`: 19,461 of
61,886); depth lanes 38–43 of ~124 since 09-05; `binance_trades` sampled by
promotion day: 06-20 8/44, 07-10 17/49, 07-25 12/47, 08-10 12/44, 08-25 5/66,
09-01 15/51; `hyperliquid_wallet_flow` over its whole life 225 of 950 runs
short = **7.5 % of fills absent from curated** (227,086 promoted of 245,387
clean). Funding (inline summary, no hourly scorer) and text (`min_age_hours: 1`)
are unaffected. Raw is intact on hot + cold, so this is repairable. PR #54 adds
`min_age_hours` (default 1 h) to `backfill-trades-replay` and text only —
`backfill-replay` (Binance depth ×2) and `backfill-stream-depth` (8 depth
lanes) still have no minimum age (commented on the PR). Repair of the
historical rows touches curated data → Decision queue. (2) **The shared-run-dir
collision is still corrupting raw daily.** Since the restart
`binance_perp_open_interest/` has 220 mixed-symbol runs of 374, 41 torn
`clean/events.jsonl` lines and 20 worker crashes (JSON decode of a
half-written line by another lane's replayer, plus `PermissionError` races on
the shared `replay_summary.json`) — all three lanes die in the same second
(09-02 20:36:07, 09-04 21:36:48). `bybit_perp_liquidations/`: 56 mixed of 70,
11 torn lines. The fix (`source_suffix`) is on disk in `ops.live.local.json`
(undeployed) and in PR #54. (3) **Liquidation lanes:** 230 of the 260 errors
are the 7200 s kills (every run of all four lanes); 69/70 Bybit and 55/60 OKX
runs have no replay summary; data is on disk. The 25 h rule is code in PR #54
and the local config carries no explicit pin, so a redeploy on `main` alone
leaves this unfixed. (4) **Config drift / ordering hazard.**
`ops.live.local.json` (edited 09-02 22:35Z, 115 jobs / 112 enabled) is ahead
of the running config (100 jobs) and of `main`: its 12 OI curation jobs and
`min_age_hours` args need PR #54's code (`main` silently drops `min_age_hours`
for trades scorers; health flags the 12 jobs `stale_job`). `source_suffix` is
supported on `main`. **Merge #54 first, then redeploy** — the reverse order
deploys the OI curation chain with live-segment scoring and no liquidation
timeout fix. (5) Transient, self-healed: 4 fapi transport errors (SSL EOF /
WinError 10054), 6 Deribit 503s 09-05 09:02–09:35Z. (6) Hygiene: archived the
two orphaned heartbeat files (`binance-liquidations-worker`,
`bybit-liquidations-worker`) via `ops-prune-stale-workers --apply` →
`ops/archived_standalone_workers/20260907_144114` (clears the four
`unmanaged_*` findings). **The test suite writes to the live archive:**
`tests/test_ops.py` runs the real runner with `mock` jobs and no
`output_root`, so every `pytest` run adds run dirs under `raw/market/mock/`
(56 now, two from this audit's own test run) — the source of the standing
`unconfigured_lane:mock` warning (open item 16). `heartbeat_history.jsonl` is
**5.8 GB** (27 KB per row, ~80 MB/day; open item 12).
`scripts/redeploy_runner.ps1` starts the runner without redirecting
stdout/stderr, so `runner.log` has not been written since the 08-25 boot-task
start and a runner-process crash would leave no trace (open item 17). V1 tasks
`BinanceIV Collect History` / `Collect Deribit` still run (cutover step 4,
owner).

**Deployed 2026-09-08 00:29Z** (owner, elevated `redeploy_runner.ps1` on
`main 50f44d7` = PRs #54/#55/#56 merged 09-07 17:03Z), **verified 09:30Z (9 h):**
runner pid 35660, 112 jobs / 31 pooled, health `status=warn` with the single
finding `offload_stuck_above_baseline:4`. 3,861 job results, 3,859 success /
2 error (both fapi transport exits, self-healed). **Every 09-02 and 09-07
defect that the redeploy could fix is fixed live:** (a) the four liquidation
lanes have run 9.02 h continuously — no `timed out after 7200s` since the
restart; (b) the OI lanes write to `binance_perp_open_interest_{btcusdt,ethusdt,solusdt}/`
(18 runs each, single product, 0 torn lines, 17/17 successes, 0 errors); the
legacy shared dir and `bybit_perp_liquidations/` stopped receiving runs at
00:23Z / 00:10Z; the Bybit lanes write to `bybit_perp_liquidations_<symbol>/`;
(c) the OI curated dataset exists: `curated/research/open_interest` holds 408
promotions / 12,841 rows (357 legacy-dir runs + 17 per symbol dir), 321
legacy runs quarantined (the mixed-symbol / torn ones, by design), the 12 OI
curation jobs run on cadence; (d) **trades-lane truncation has stopped**: 0 of
73 runs promoted after 01:30Z on `binance_trades`, `bybit_perp_trades`,
`okx_trades`, `hyperliquid_wallet_flow` are short. **Depth lanes still truncate
as predicted** (7/15 `binance_depth`, 6/16 `coinbase_depth`, 6/16 `okx_depth`
since 01:30Z) — the two depth scorers have no minimum age; autonomous fix
queued (open item 18). Owner also **disabled the V1 options tasks** — cutover
step (4) done, plant lanes are the sole options collectors. Residue: the 4
stuck runs are 3 restart partials (08-30 ×2, 09-01) plus the torn OI run
`20260902_203608`; the three new `bybit_perp_liquidations_<symbol>` dirs (and
`okx_perp_liquidations`) have no offload row → Decision queue; `runner.log`
still not written (item 17). D: free fell 908 → 830 GB in a day from
`D:\open-weights` (owner activity, not the plant).

**Previous ops audit:** 2026-09-02 — **runner healthy, options-IV cutover live; the
three lanes added 2026-08-25 have been defective since deploy day.** SYSTEM
runner redeployed by the owner 2026-09-01 ~12:32Z (PR #51 merged 12:30Z), so
merged == deployed for the first time since 08-09; heartbeat fresh, 100 enabled
jobs, 29–31 pooled. Every trade/depth/funding/wallet-flow/text lane and every
promote/quarantine/score/offload job: 0 errors since the restart, newest raw
run ≤ 30 min on all hot lanes. Options-IV lanes on cadence with 0 errors (96
Binance chain + 287 Deribit snapshots in 24 h); V1 tasks still writing in
parallel, so runbook step (3) is satisfied — step (4) is the owner's. G: 194 GB
free (up from 76 GB on 08-24: the offload levers worked), D: 1.05 TB. Offload
12:00Z pass: 54 runs / 0.99 GB moved, 0 failed, 1 stuck. **Findings, all fixed
on `fix/lane-worker-names-oi-replay` (config changes need the redeploy):**
(1) **Lock-collision crash loop since 2026-08-25 10:44Z** — the three
open-interest lanes reused `worker_name: binance-futures-rest-funding` and the
three Bybit liquidation lanes all used `bybit-liquidations-worker`; the
standalone-worker lock is keyed by that name, so one lane per group ran and the
rest failed every 5 s with "standalone worker already active" — 39,665 of
48,598 job results in the last 24 h, 308k since 08-25, and it survived the
09-01 redeploy because every job *name* was unique. Fix: unique worker names in
both configs, loader now rejects shared names, hygiene test pins it. (2)
**Open-interest runs were never replayable** — all 245 scored runs carry
`invalid_mark_price` because the funding replayer required a positive `price`
and OI carries `price: null` by contract (value in `size`). Fix: replayer
scores `open_interest` rows on `size` (finite, ≥ 0; `invalid_open_interest`
finding, `price` must stay None), **STANDARDS v10**, `backfill-trades-replay
--funding` added so the mis-scored runs can be re-issued; tests pin it.
Curation chain shipped as STANDARDS v11 (PR #54; see `docs/HISTORY.md` 2026-09-02). (3) **`hyperliquid-leaderboard-snapshot`
never ran in the runner** — its live-config `output_root` had a single
backslash before `raw` (= a carriage return), so mkdir failed with WinError 123
on both attempts. Fix: path corrected in the live config, loader rejects
control characters, hygiene test pins it. The interim per-user daily task has
17/17 snapshots since 08-17, so there is no capture gap. Smaller: Bybit/OKX
liquidation workers are killed by the runner's 7200 s subprocess timeout every
two hours (126/133 Bybit runs have no replay summary — data on disk, never
scored); the disabled `binance_perp_liquidations` lane left 4,460 near-empty hot
run dirs (now `age_only` offload); `bybit_perp_liquidations`,
`okx_perp_liquidations`, `hyperliquid_leaderboard`, `hyperliquid_retro_fills`
and the limitless lanes remain `unconfigured_lane` for offload.

**Deployed 2026-09-02 16:03Z** (owner, elevated `redeploy_runner.ps1` on `107a235`):
runner up with 100 jobs / 31 pooled; all six previously colliding lanes hold their
own lock (`binance-futures-rest-open-interest-{btc,eth,sol}`,
`bybit-liquidations-worker-{btc,eth,sol}`) with fresh heartbeats, 0 errors since
the restart (the last `standalone worker already active` row is 16:02:44Z,
pre-restart). `hyperliquid-leaderboard-snapshot` succeeded on its first runner
run (44,554 rows, `parse_ok`), so the interim `HyperliquidLeaderboardDaily` user
task was disabled (not deleted) the same hour. Options-IV lanes resumed on
cadence. Same-day owner decisions (OI curated dataset v11, liquidation lane
timeout rule) shipped in PR #54 — see `docs/HISTORY.md` 2026-09-02; V1 task
disable stays queued ("not yet").

**Verified 2026-09-02 20:06Z (4 h after the restart):** `binance-{btc,eth,sol}-open-interest`
and `binance-futures-rest-funding` 8 successes each, 0 errors (1800 s segments);
1,529 success / 8 error job results since 16:03Z (pre-restart 24 h: 9,062 /
38,563), 0 `standalone worker already active` rows, six new per-lane locks
present. All 8 errors are the known 7200 s subprocess kills of
`bybit-{btc,eth,sol}-liquidations` + `okx-swap-liquidations` (18:03Z, 20:03Z): the
runner read its config at 16:03Z, before `subprocess_timeout_seconds: 90000`
landed on disk (PR #54, 16:19Z), so that fix is not deployed yet.
`hyperliquid-leaderboard-snapshot` next run 2026-09-03 16:03Z;
`HyperliquidLeaderboardDaily` confirmed Disabled. **New finding — same-second
run-dir collision:** run dirs are `<source>/<YYYYMMDD_HHMMSS>` with no symbol
component (`prepare_run_paths`), and the three OI lanes (shared
`binance_perp_open_interest/`, synchronized 1800 s segments) and the three Bybit
liquidation lanes (shared `bybit_perp_liquidations/`) start their segments within
the same second, so they append into one run dir: 13 run dirs for 21 OI segments,
9 of the 12 closed OI runs hold 2-3 symbols interleaved and score
`non_monotonic_event_time` (non-replayable); only the 3 single-symbol runs are
replayable; one torn `clean/events.jsonl` line from the concurrent appends. Both
post-restart Bybit runs are mixed (31 of 135 historical Bybit runs already were).
Not fixed here — see Decision queue. Note: the shared checkout on the box has
been on `feat/open-interest-curation-v11` (PR #54, unmerged) since 16:19Z, so
`run-job` child processes import that code while the runner itself is 107a235.

**Verified 2026-09-02 20:06Z (4 h after the restart):** `binance-{btc,eth,sol}-open-interest`
and `binance-futures-rest-funding` 8 successes each, 0 errors (1800 s segments);
1,529 success / 8 error job results since 16:03Z (pre-restart 24 h: 9,062 /
38,563), 0 `standalone worker already active` rows, six new per-lane locks
present. All 8 errors are the known 7200 s subprocess kills of
`bybit-{btc,eth,sol}-liquidations` + `okx-swap-liquidations` (18:03Z, 20:03Z): the
runner read its config at 16:03Z, before `subprocess_timeout_seconds: 90000`
landed on disk (PR #54, 16:19Z), so that fix is not deployed yet.
`hyperliquid-leaderboard-snapshot` next run 2026-09-03 16:03Z;
`HyperliquidLeaderboardDaily` confirmed Disabled. **New finding — same-second
run-dir collision:** run dirs are `<source>/<YYYYMMDD_HHMMSS>` with no symbol
component (`prepare_run_paths`), and the three OI lanes (shared
`binance_perp_open_interest/`, synchronized 1800 s segments) and the three Bybit
liquidation lanes (shared `bybit_perp_liquidations/`) start their segments within
the same second, so they append into one run dir: 13 run dirs for 21 OI segments,
9 of the 12 closed OI runs hold 2-3 symbols interleaved and score
`non_monotonic_event_time` (non-replayable); only the 3 single-symbol runs are
replayable; one torn `clean/events.jsonl` line from the concurrent appends. Both
post-restart Bybit runs are mixed (31 of 135 historical Bybit runs already were).
Not fixed here — see Decision queue. Note: the shared checkout on the box has
been on `feat/open-interest-curation-v11` (PR #54, unmerged) since 16:19Z, so
`run-job` child processes import that code while the runner itself is 107a235.

**Previous ops audit:** 2026-08-17 — **market/text capture healthy; Hyperliquid
stalled awaiting the elevated restart.** Manual markers only (the health command
was not re-attempted after the 08-09 timeouts). SYSTEM-runner heartbeat fresh
(status `running`, 23 pooled slots / 22 distinct jobs); job results since 08-09:
38,233 success / 43 error (99.89%) — every error a transient collector network
timeout or venue disconnect with clean restart, most on the Binance REST perp
and depth lanes. All 22 SYSTEM-runner lanes fresh (newest raw run ≤ 29 min).
G: 379 GB free, D: 1.8 TB free. Latest offload pass (2026-08-17T12:34Z,
`mode:apply`): 69 runs / 2.3 GB moved byte-verified to cold, 0 failed, 0
stuck-unaccounted, backstop idle (0 candidates). Quarantine intake last 7 days
is low (2–13 runs/lane) except the Binance perp REST lanes (46–63/lane),
consistent with their known REST-timeout profile. Findings: (1) **the
Hyperliquid bridge is stopped** — newest run 2026-08-10, ~7.5 days dark; see
Current state (prospective-only gap, resumes at the elevated restart). (2) The
offload report `status:warn` is solely `unconfigured_lane` findings; two of the
seven, `limitless_books` and `limitless_series_registry`, are **actively
writing right now** (newest runs 1–4 min old) from outside the ops runner with
no offload/retention coverage on G:, while three sibling limitless lanes are
~66 days stale — owner call needed on retention/offload config for these (see
Decision queue context in the limitless docs). (3) Hygiene: the unconfigured
`mock` lane holds 98 hot run dirs; `coinbase_*_usdc` and `kalshi_crypto_quotes`
lane dirs are empty leftovers.

**Post-audit review of PR #42 (2026-08-17, same session):** the pre-merge review
found three lane defects that would have fired at the pending elevated restart;
all fixed on the PR branch + local config: (a) a cap-sized `userFillsByTime`
response permanently stalled that wallet — the poller raised and never advanced
the high-water, so the window re-capped identically forever; it now pages
forward to the last complete timestamp and marks the poll incomplete. (b) The
lane's 300 s delay/clock-skew gates would have quarantined the entire
post-outage catch-up at capture — and since quarantined rows never reach clean,
the durable scan couldn't suppress them and every segment refetched and
re-quarantined the same growing window (the bfr lesson at 60 s scale). Gates
are now resume-window-sized (90 days) in the code defaults and in
`ops.live.local.json` (backup: `ops.live.local.json.bak-20260817-hyperliquid-gates`).
(c) The `score-hyperliquid-wallet-flow` window (`max_age_hours: 6`) could never
score a run torn by an outage longer than 6 h, stranding its rows out of curated
while the durable scan suppresses their refetch; score/promote/quarantine
windows widened to 336 h in the local config. **Timing note for the owner:** the
08-10 torn run `20260810_000001` (3,290 clean rows, no replay summary) is healed
automatically by the widened score job only if the elevated restart happens
before ~2026-08-24; after that, rescue it manually with
`backfill-trades-replay --stream` + a promote pass using a wide `--max-age-hours`.

**Previous ops audit:** 2026-08-09 — **existing capture markers fresh; Hyperliquid
prospective collection live.** The official health command exceeded both bounded
30 s and 60 s attempts, so no clean overall verdict is claimed from it. Manual
markers showed a fresh SYSTEM-runner heartbeat, 23 current jobs, success as the
latest counter-tracked status, about 376.6 GB free on G: and 1.95 TB free on D:;
the latest offload report had zero failed moves and zero stuck-unaccounted runs.
The owner then approved the frozen 10-wallet Hyperliquid lane. A scratch probe
proved capped-response handling and cross-run dedup; the native lane passed the
full suite. Guarded redeploy stopped safely at the non-elevated SYSTEM boundary.
A hidden user-level bridge is therefore collecting from the final prospective
boundary `2026-08-09T00:45:48Z`; its heartbeat and all ten wallet polls are fresh,
with zero poll errors. The live config and concurrency change will be adopted by
the SYSTEM runner at the next elevated deploy/reboot.

**Earlier ops audit:** 2026-08-01 — **capture healthy; aged-run accounting repaired
without raw deletion.** All 22 collectors were fresh, heartbeat ~14 s, and G:
had 384.45 GB free. The 17,809 aged unaccounted run directories were classified
`aged_unaccounted` with bounded diagnostics and quarantine index rows: 17,809
successes, 0 failures. Raw remained in place until the existing byte-verified
cold move; the latest official offload report shows `stuck_unaccounted=0`,
`failed=0`, and the audit baseline is reset to 0. The audit also exposed a real
single-slot scheduling fairness bug: three RSS maintenance jobs near the end of
the live config were stale while the RSS collector stayed fresh. The branch fix
selects the oldest due maintenance deadline and allows one normal 51-53 minute
manifest pass before declaring a queued job stale. Until the elevated restart,
health remains WARN only for those three stale RSS maintenance jobs; collection
itself remains live.

**Earlier ops audit:** 2026-07-16 — **plant GREEN before text deployment; RSS
initial verification GREEN.** Pre-deploy health's sole finding was the expected
`offload_stuck_above_baseline:17519`, exactly the forecast 07-05 crash cohort;
heartbeat 2.3 s, all 81 enabled scheduled jobs' latest rows successful, all 21
collector workers fresh, quarantine ratios 0 where reported, **G: 436.7 GB
free**, offload same-hour with 42 moves / 0 failures. PR #35 merged as
`496075b`; owner ran the guarded elevated redeploy at 2026-07-16 11:36 UTC and
the new runner confirmed healthy as `pid=27212`. RSS collector + scorer +
quarantine + promoter are enabled; the worker is fresh and the first segment
captured **121 clean rows across all five feeds** (25 CoinDesk, 30
Cointelegraph, 20 The Block, 36 Decrypt, 10 Bitcoin Magazine), with zero
duplicate keys, missing timestamps, or future timestamps. The initial
maintenance jobs are queued behind the startup research-manifest pass and will
clear their first-run health warnings as that slot turns over. Reddit remains
disabled pending the approved OAuth credential file.

**Same-day RSS acceptance checkpoint (16:35 UTC, ~5 h live) — adversarial
live audit, NO code defect found.** Full chain verified on live data:
10/10 closed segments scored `replayable:true` and promoted **exactly once**
(promotion index: 10 distinct runs, 0 re-promotions; curated 295 rows == index
sum; per-run parquet counts == `promoted_rows`; layout
`v2/source=rss/instrument=<feed>/event_date=<ingestion date>` with all envelope
+ provenance columns). The 11:30 pre-redeploy worker was hard-killed mid-segment
and **self-healed exactly as designed**: `backfill-text-replay` scored it at
13:07 (the 1 h `min_age` floor correctly deferred the 12:02 pass) and the next
promote pass promoted its 121 rows at 13:16 — no stranded orphan (the funding
lesson holds for text). The kill also exercised the at-least-once cursor
contract live: the first post-restart segment re-emitted the 121-key window
(curated carries exactly those 121 keys ×2 and **zero other duplicates**), and
the following segment emitted 1 row — the persisted `_cursors` seen-map dedups
across segments. `ingestion_ts` monotone in every run; `event_date` ==
ingestion date on all 295 rows; 0 quarantined events; 0 poll errors across
~675 conditional GETs; quarantine index empty (no quiet segment yet — that
path stays unverified until a zero-item window occurs); rotation exactly
30 min + ~5-6 s redispatch; steady state 1-6 rows/segment (probe-consistent).
Live churn validated the source-clock design: Decrypt re-served ~20 old items
in one poll (one claimed publish ts ~199 days old) — captured as new
sightings, flagged non-gating `stale_source_ts`, `ingestion_ts` stayed the
axis. Warnings (not defects): the missing live `archive-offload-text` job (see
the 2026-07-26 dated check) and a cosmetic one — text segment summaries always
report `deadline_reached=false` because the collector's own deadline ends the
stream before the pipeline's check; rotation itself is proven by the cadence.

**Earlier ops audit:** 2026-07-12 — **plant GREEN today; two self-healed network
incidents since 07-04; an orphan wave crosses the offload fence ~07-15.**
Health `status=warn` with exactly one finding,
`offload_stuck_above_baseline:14215` (heartbeat ~1.4 s) — **PR #28's growth
gate working as designed**: the stuck cohort grew **+4** (all
`binance_perp_funding` restart partials dated 06-27..07-02, ~500 KB total). So
the 07-04 "closed population" claim is wrong in the small: **the funding lane
mints one permanent orphan per worker restart** — its replay summary is written
inline only at clean segment close and it has no hourly catch-up scorer (trades
and depth do), which is also why funding is the largest historical stuck lane
(2,465). Box **rebooted 2026-07-11 ~15:50 UTC** -> runner now on `main`
`b3cf669`, so **PRs #26/#28/#31 all deployed**. Jobs since boot: **8,236/8,262
success (99.69%)**; all 26 errors were fapi transport failures (timeouts/SSL)
in the first ~35 min after boot + one 21:27 blip, all self-healed; **0 job
errors on 07-12**. Incidents: **(1) 07-05 ~11:00-17:00 UTC all-venue network
outage** — all 21 lanes churned (WS lanes ~42-46 worker restarts each; the 3
fapi REST lanes crash-looped at ~10 s cycles -> ~600 partial run-dirs each;
binance spot depth x2 ~404 each); promotions still held 42-45/lane that day, so
curated holes are intraday, order ~1-2 h. **(2) 07-11 07:00-15:50 UTC
fapi-reachability degradation** (REST lanes only: 177/66/218 errors; WS lanes
unaffected), ended by the reboot; funding coverage 32/48 that day; gapless
aggTrades self-backfilled (240 promotions) and the slow-cycle partials promoted
(perp depth 203) — so funding is the only lane with a material 07-11 hole
(~8 h thin), while every lane carries the small 07-05 intraday holes. All 21 lanes now fresh (every promotion index shows promotions within
minutes of this audit); quarantine ~0; **G: 468.8 GB free** (+36 vs 07-04);
offload live (index 23,347 rows, +563; newest move same-hour; 0 failures).
`normalized/{market,trades}` now **83.2 GB / 5.5 M files** (+17 GB in 8 d,
~2.1 GB/day) — open item 2 remains the main plant-side G: burn. **Inbound:
~3,417 unaccounted run-dirs dated 07-03+** (dominated by the 07-05 crash
cohort — fast-loop partials the 168 h catch-up scorers never scored, i.e.
unscorable debris) start crossing the 10-day offload fence 2026-07-13, bulk
~07-15 -> `stuck_unaccounted` steps from 14,215 to **~17.5k** and the health
warn grows daily until the queued cleanup/backstop decision lands (see the
updated decision-queue entry).

**Ritual:** if this stamp is more than ~3 days old at session start, audit the
live plant first — see `CLAUDE.md` "Quality gates".

(Previous audit 2026-07-04: green, 99.76% jobs, curated fresh on every lane;
its material finding was the stuck-cohort re-measure **14,211, not 16** — a
stale 06-22 count carried forward — plus the detection gap that health never
read offload reports, fixed same day as PR #28. Full narrative in
`docs/HISTORY.md` 2026-07-04. The resolved 2026-06-17 G:-full incident —
Kalshi normalized blind spot, ~1 h data loss, Kalshi turned off — lives in
`docs/HISTORY.md` 2026-06-17; its live remnants are the Kalshi-off state
above, the stuck-cohort + normalized-retention items below, and Kalshi raw
preserved on D:.)

---

## Open work items (rough value order)

**PARKED** items are extended building — not picked up without an explicit
owner ask (safe-shaping directive above).

0. **Adaptive wallet-cohort program (owner-directed 2026-08-17 — ACTIVE).**
   Owner directive: don't track only a fixed cohort; select wallets by an
   adaptive rule, backfill deep history for backtesting, and if the screen shows
   signal, move the selected cohort to a fast (WebSocket) feed. Methodology
   guard: adaptive selection + retrospective backfill is survivorship-biased by
   construction — the backtest is a *screen* only; the frozen 10-wallet lane
   (§4.7) stays as the clean prospective evidence, and honest point-in-time
   selection becomes possible only from leaderboard snapshots captured from
   2026-08-17 onward. Feasibility probes (2026-08-17): leaderboard = 41,903
   wallets with day/week/month/all-time PnL/ROI/volume (current state only);
   fill history depth is inversely proportional to activity — top-1000-by-month-
   volume sample: median 68 d lookback, only ~17 % reach 365 d.
   - **Phase 1a (built 2026-08-17, awaiting merge + elevated restart):**
     `hyperliquid-leaderboard-snapshot` raw-only reference lane (STANDARDS §4.8),
     daily job in the live config; interim per-user daily scheduled task
     `HyperliquidLeaderboardDaily` covers capture until the restart.
   - **Phase 1b (approved scale: top 1,000 by month volume):** one-shot
     retrospective fills backfill, each wallet as deep as the public API allows
     (~2–3 GB expected), written to `raw/market/hyperliquid_retro_fills/` as a
     clearly-tagged retrospective dataset via a local `artifacts/` script —
     NEVER merged into the prospective curated tree.
   - **Phase 2 (owner gate):** walk-forward screen — rule computed only from
     fills ≤ each rebalance date; results discounted for universe survivorship.
     Backtests live OUTSIDE this repo (publication contract: no model
     experiments); the plant only ships the datasets.
   - **Phase 3 (owner gate, PARKED until Phase 2 passes):** WebSocket
     `userFills` subscription lane for the adaptive cohort (sub-second delay vs
     ~37 s median REST polling).

1. **D:\market_archive legacy history — decide retention or merge.** The pre-2026-06-08
   D: archive is kept read-only as history. Decide: backfill/merge its runs into the
   G: curated dataset (score with `backfill-trades-replay` / `backfill-stream-depth
   --score-only`, then let the promote jobs pick them up) or declare it cold history
   and leave it. Blocks nothing, but the disjoint pre-cutover data limits historical
   research coverage.
2. ~~**`normalized/{market,trades}` retention (no longer minor).**~~ **DONE
   2026-09-10/11: layer retired (v13, `normalized_parquet: false` everywhere,
   live 15:06) and the 229.7 GB / 15.43 M-file tree verify-moved to
   `D:\market_archive_cold\normalized\`, FAILED 0; G: 131 -> 391 GB free. Details
   in the Decision queue entry.** Original item: 66.2 GB as of
   2026-07-04, growing ~3 GB/day, and still unmanaged: `archive-offload` is
   raw-only and `cleanup` only removes zero-byte parquet. This was the primary
   plant-side driver of the -56 GB G: burn 06-30..07-04. Same blind-spot shape
   as the Kalshi normalized tree that caused the 06-17 G:-full incident, just
   ~20x slower. Needs an offload/retention policy (code change; data-lifecycle
   -> owner sign-off on the policy, implementation is autonomous).
   *2026-09-10: measured 229 GB / 15.4 M files (market 197.6 GB, trades 31.7
   GB), ~2.4 GB/day, G: 136 GB free; no in-plant data consumer (two maintenance
   jobs only walk it for stats: manifest, cleanup). Proposal in the
   Decision queue: stop writing (config, 20 lanes) + verify-move the tree to
   the cold tier + retire section 2.2 in STANDARDS. All three done by 2026-09-11
   00:12.*
3. ~~Surface `stuck_unaccounted_count` in monitoring~~ **DONE — PR #28**
   (offload report persisted + growth-gated `health` finding; root-cause
   narrative in `docs/HISTORY.md` 2026-07-04). **Deployed at the 07-11 boot and
   verified live 07-12**: it caught the +4 cohort growth within a day. The
   07-05 wave crossed the offload fence as forecast (~17.5k). **Cleanup and the
   durable preserve-first backstop landed locally 2026-08-01:** all 17,809 runs
   were classified with 0 failures and the live offload report is at 0 stuck;
   audit with `--stuck-unaccounted-baseline 0` now.
4. **PARKED — Phase 6 candidate: inverse (coin-margined) BTCUSD perps.** Natural next
   instrument-expansion step after the linear-perp triangle. Note: Binance USDT-M
   *websocket* is jurisdiction-blocked from this box (REST works — see Constraints),
   so plan venue choice accordingly (Bybit/OKX inverse WS, or Binance dapi REST
   mirroring the fapi REST lanes).
5. **PARKED — OKX funding channel.** Deferred from Phase 5. Would mirror the
   `binance-futures-rest-funding` lane (`funding-rate` channel or REST poll) so both
   perp venues carry funding context.
6. **PARKED — MEXC depth → provable `sequence` upgrade.** The pushed `version` is already
   captured as `metadata.mexc_version`; if live frames prove it dense per symbol,
   upgrade the lane the way Bybit depth was upgraded (`data.u` +1). Until then depth
   stays `none_native`.
7. **PARKED (touches curated data — owner-gated anyway) — re-promote pre-fix
   Binance depth history.** Binance depth partitions
   collected before commit `084f8c9` (2026-06-09) lack the leading synthesized
   `snapshot` row, so self-contained replay of those dates needs re-promotion from
   raw. Only matters if historical self-contained replay is wanted.
8. **PARKED (moot until a non-BTC Kraken pair exists) — Kraken checksum precision
   table for non-BTC/USD pairs.** `_KRAKEN_BOOK_PRECISION`
   covers BTC/USD only; other pairs fall back to `none_native`. Moot until a non-BTC
   Kraken pair is actually collected; could auto-fetch from REST `AssetPairs`.
9. **PARKED — day-bounded rotation as the default run model.** `--rotate-at-midnight` exists
   and works; the live model is 30-min wall-clock segments (`max_segment_seconds=1800`).
   Parked — analysts pull by `event_date` partition, so per-run boundaries rarely matter.
10. ~~fapi REST 429 handling — honor Retry-After / pace cold-start bursts~~
    **DONE — PR #31.** The default fetch path now honors `Retry-After` on 429
    (bounded: 3 attempts, 2 s default / 60 s cap; a 418 IP-ban raises
    immediately, never retried) and seeded aggTrades catch-up polls pace 0.25 s
    between pages (first page of every poll stays immediate — steady state
    unchanged). **Deployed at the 07-11 boot.**
11. **PARKED (real refactor) — zero-gap segment rotation.** The ~5–8s WS reconnect between segments costs
   ~0.3–0.4% per segment. Eliminating it means separating connection lifecycle from
   file lifecycle in the collector core — a real refactor, parked unless that loss
   starts to matter.
12. **Ops-root JSONL log rotation/retention.** `job_runs.jsonl`,
    `heartbeat_history.jsonl`, and `worker_events.jsonl` grow unbounded (~3–5k
    rows/day). The 2026-06-12 audit made health tail-read the run log (cost
    contained), but the files themselves still need a rotation or retention policy
    — fold into `run_cleanup`. *Measured 2026-09-07: `heartbeat_history.jsonl`
    is 5.8 GB (each row embeds the full 100-job counter map, ~27 KB, ~2,900
    rows/day = ~80 MB/day on the SSD), `job_runs.jsonl` 554 MB, `worker_events`
    150 MB — the ops root is 7 GB. No longer minor; autonomous fix.*
    *2026-09-08: `heartbeat_history.jsonl` rotation on
    `fix/heartbeat-history-rotation` — the history now uses the existing
    `RotatingJsonlSink` (numbered parts `heartbeat_history.<n>.jsonl`, roll at
    256 MB) extended with `max_files=8` retention and a non-fatal
    `on_rotate_error="warn"` mode (a roll blocked by a reader on Windows is
    deferred 10 min with one warning line, never a traceback per heartbeat).
    ~2.3 GB / ~4 weeks bound, no config change; collectors keep the old
    defaults (no pruning, fail-loud). **Retention = deletion, so the policy is
    the owner's: merging PR #61 is the approval.** Merged != deployed (runner
    code). NOTE for the first post-deploy heartbeat: the live 5.8 GB file becomes
    part 1 whole and is pruned only after 8 further rolls (~4 weeks); disposing
    of it earlier is a separate Decision-queue item. `job_runs.jsonl` (554 MB) is deliberately NOT rotated yet: health
    tail-reads it and the audits use it for since-restart success rates; a
    rotation there needs the health reader to follow the rotated files.*
16. **Test suite writes into the live archive (found 2026-09-07).** The
    `run_ops_runner` tests in `tests/test_ops.py` dispatch `mock` jobs without
    an `output_root`, so `run_mock` falls back to `default_output_root()` =
    `G:\market_archive\raw\market\mock` — 56 run dirs so far, +2 per `pytest`
    run, and the cause of the permanent `unconfigured_lane:mock` offload
    warning. Fix: an autouse `conftest.py` fixture pointing every
    `MARKET_DATA_*_ROOT` at `tmp_path` (hermetic by construction), then delete
    the `mock` lane dir (owner nod — it is test debris, not data). Autonomous.
    *2026-09-08: fixture landed on `fix/test-hermetic-roots` (`tests/conftest.py`
    points `MARKET_DATA_ARCHIVE_ROOT` at a per-test temp dir and clears inherited
    per-root overrides; `test_suite_default_roots_are_hermetic` pins it).
    Merged as PR #59; the debris (72 run dirs by then) was deleted with the
    owner's nod the same day — item CLOSED.*
17. **`redeploy_runner.ps1` discards runner stdout/stderr (found 2026-09-07).**
    Its `Start-Process` has no `-RedirectStandardOutput/-RedirectStandardError`,
    unlike `run_ops_runner.ps1` (`*>> runner.log`), so `runner.log` last grew at
    the 08-25 boot start and a runner-process crash after a manual redeploy
    leaves no trace; the script's own "check runner.log" warning is misleading.
    Autonomous fix (ASCII-only `.ps1`, parse-check). *2026-09-08: fixed on
    `fix/redeploy-runner-log` — the relaunch goes through a hidden PowerShell
    child that appends stdout+stderr to `runner.log` (same `*>>` posture as the
    boot script) and writes a dated relaunch marker first; hygiene test pins
    the redirect in both scripts. Takes effect at the NEXT manual redeploy (the
    current runner was launched by the old script and stays unlogged).* Review
    residue, not fixed here: PS 5.1 `*>>` writes UTF-16LE while both scripts'
    `Out-File -Encoding utf8` markers are UTF-8, so `runner.log` from the BOOT
    path is already a mixed-encoding file (Get-Content renders the python output
    spaced). The redeploy path now writes all its lines under one redirect;
    aligning `run_ops_runner.ps1` the same way is a one-line follow-up. The
    reviewer's altitude suggestion — have the redeploy child run
    `run_ops_runner.ps1` itself instead of a hand-copied launch line — is
    recorded as an option; it needs a `-SkipMutex` switch for non-elevated use.
18. **Minimum-age floor for the two depth scorers (found 2026-09-07, still
    live after the 09-08 redeploy).** `backfill-replay` (`score-binance-depth`,
    `score-binance-depth-usdc`) and `backfill-stream-depth` (`score-stream-depth`,
    8 lanes) score the live 1800 s segment every ~77 min; the promoter then
    indexes the partial run for good. ~40 % of depth runs promoted since the
    redeploy are short. Fix = the same `min_age_hours` (default 1 h) PR #54 gave
    the trades/text scorers, threaded through `backfill_replay_summaries` and
    `run_backfill_stream_depth` + arg-survival tests; config needs no change
    (default applies) but the runner must restart to pick up the code for the
    scheduler-thread jobs — collector subprocesses import the checkout, the
    maintenance jobs run in-process. Autonomous PR; deploy at the next redeploy.
    *2026-09-08: fix on `fix/depth-scorer-min-age` — `--min-age-hours` (default
    1 h, `0` disables) on both `backfill-replay` and `backfill-stream-depth`,
    runner dispatch defaults pinned, `skipped_too_recent` surfaced in the
    stream-depth report; 6 regression tests in `tests/test_scorer_min_age.py`.
    Merged != deployed: the depth lanes keep truncating until the runner
    restarts on this code.* **Follow-up idea (from the PR review, not built):**
    the floor guards the two hourly summary writers, but the root cause is that
    `promote_replayable_runs` promotes any run with a replayable summary and
    the run-keyed index never revisits — a manual `replay-depth` on a live run,
    or `--min-age-hours 0`, re-opens the hole. A segment-close marker that the
    promoter requires (or the scorer refuses runs without) would close every
    path at once. Contract-adjacent (touches what "promotable" means) → needs an
    owner nod before building.
13. ~~Verify OKX/Bybit trades subscribe-replay behavior over live frames~~
    **DONE — verified 2026-07-06, no code change needed.** Live probe (2
    independent runs, 8 connections: OKX spot + swap, Bybit spot + linear,
    BTC): **zero trade-ID re-delivery** across back-to-back resubscribes —
    neither venue replays prior prints on subscribe, unlike Kraken (last-50
    `snapshot`) and Coinbase (`last_match`). Bybit labels every first
    `publicTrade` push `type:"snapshot"` but its content is fresh (boundary
    prints <=21 ms old that the previous connection never received — they
    shrink the rotation gap, they don't duplicate). No `subscribe_replay`
    tagging needed; curated OKX/Bybit trades carry no reconnect duplicates
    from this mechanism. Method + numbers in `docs/HISTORY.md` 2026-07-06.
14. **Local-only modelling raw lanes are unconfigured in `archive-offload`.**
    A few raw lanes that exist only in the gitignored local config surface as
    benign `unconfigured_lane` warnings every offload pass and have no retention
    bound (tiny today, but unbounded). Fix: add per-lane `gate: age_only` entries
    in the local-only `ops.live.local.json` (lane identities/specifics stay local
    per the public-safe contract). Left unactioned this session: tiny, not the
    G:-full cause, and touching local-only modelling-data lifecycle wants owner
    awareness.

15. **ACTIVE — text-capture P1 lanes (owner-approved 2026-07-13; NOT parked).**
    Two native lane families: `text-reddit` (fixed sub list, OAuth
    client-credentials polling of `/new` posts+comments, ~100 QPM budget) and
    `text-rss` (5 crypto news feeds, 1-5 min conditional-GET polling). Raw
    text only at capture (no capture-time NLP/filtering); envelope per row:
    `source`, `source_id`, `source_ts` (platform-claimed), `ingestion_ts`
    (plant clock, authoritative), poll metadata, untouched raw payload; dedup
    `(source, source_id, content_hash)`, edits kept as new rows; standard
    quarantine -> promote, exactly one promoter per lane; archive placement
    `raw/text/{source}/...`; volume well under 100 MB/day. Sequence:
    **(a) P0 probe — RSS probe DONE** (72 h, completed ~2026-07-16: 10,740
    polls, 421 item rows = 384 new + 37 edits, zero duplicate new ids /
    missing source-ts / future source-ts, 2 transient network errors; one
    ~16 h stale Cointelegraph publish-ts outlier -> `ingestion_ts` is the
    authoritative clock, claimed `source_ts` preserved + diagnosed only;
    of the 37 edits 25 were semantic title changes and 12 raw-only feed
    churn -> the lane hashes SEMANTIC fields only, so raw churn emits no
    row); Reddit probe stays blocked on the owner-created OAuth app
    (client id+secret dropped at `G:\market_archive\ops\reddit_app.json`,
    outside the repo; no account password involved) — the lane ships
    probe-less on the conservative defaults (~10 QPM vs the ~100 QPM
    budget) since it cannot start without the credentials file anyway;
    **(b)** probe readout folded into (a); **(c) DONE — lane build PR #35
    merged 2026-07-16 as `496075b`**: `text-rss-worker` +
    `text-reddit-worker` job types, envelope normalizer + text quality
    gate, `replay_text_run` verdict (`no_events` quiet segments quarantine
    by design so offload accounting closes), `backfill-text-replay`
    catch-up scorer (also scores event-less crash orphans — the funding
    lesson), cross-segment dedup cursor, curated target
    `curated/research/text`, STANDARDS v8 (§4.6), CollectorConcurrency
    23 -> 25 in BOTH runner scripts, example-config job family
    (enabled:false), arg-survival regression tests + mocked-network suite;
    `/code-review` + `/security-review` run on the PR; **(d) RSS DONE —**
    collector + scorer + quarantine + promoter enabled and deployed by guarded
    restart 2026-07-16 11:36 UTC (`pid=27212`). Reddit remains pending and
    disabled until `reddit_app.json` exists; **(e) IN PROGRESS through
    2026-07-30** — acceptance = >=2 weeks continuous green capture,
    `ingestion_ts` monotone, stable dedup ratios; then it accrues silently.
    **First checkpoint 2026-07-16 ~16:35 UTC: GREEN, no code defect** — full
    raw -> summary -> promote chain verified live incl. exactly-once
    promotion, the crash-orphan catch-up path, and cross-segment cursor dedup
    (evidence in the 07-16 audit stamp above). Still unexercised: a quiet
    zero-item segment (`no_events` -> quarantine-by-design) and the
    2026-07-26 text offload wiring (dated check).
    **(f) P2 source feasibility DONE (docs-only, 2026-07-16)** —
    [`docs/text_source_p2_feasibility.md`](docs/text_source_p2_feasibility.md):
    primary-source decision matrix (auth / cost / rate limits / terms /
    retention-deletion-edit semantics / timestamps incl. `availability_ts` /
    volume / bounded P0 probes / go-no-go) for Farcaster, official project
    sources (GitHub releases, Discourse governance, Snapshot, project blogs),
    YouTube, and X. Evidence revised the hypothesized order: **official
    sources first** (keyless, $0, terms-clean — probe-ready), **Farcaster
    second** (no public keyless read endpoint exists; needs an owner unlock:
    free hosted-API account+key vs ~2 TB dedicated node), **YouTube parked**
    (third-party transcript text has no permitted path; the API's 30-day
    refresh-or-delete storage rule conflicts with indefinite accrual),
    **X standing NO-GO** (pay-per-use $0.005/post read since 2026-02-06, no
    free read tier, 24 h deletion/edit-propagation duty for stored content).
    No probe, lane, config, account, or key was created; probes are
    owner-gated — see Decision queue.

## Decision queue (owner)

Decisions waiting on the owner; agents must not act on these without an explicit OK
(see `CLAUDE.md` Governance):

**New from the 2026-12-18 audit (none decided; evidence in the audit record above):**

- **Unwedge `bybit_perp_liquidations_solusdt/20261214_001842`.** Remove (or set aside)
  the partial 3-file cold copy on the I: cold tier, and its copy on the J: mirror, so
  the next `archive-offload-cold` pass re-copies the complete hot run and appends a
  superseding index row. A deletion on the Deep pair, hence owner. Until then the job
  reports `error` every hour.
- **Stop the open-run race: deploy the offload fix or the config-only mitigation.**
  (A) merge the code fix (branch `claude/offload-skip-open-runs`) and restart the
  runner to deploy it (in-process code); or (B) config only: per-lane
  `"min_age_days": 2` on the six liquidation lanes of `archive-offload-cold`
  (`bybit_perp_liquidations_{btcusdt,ethusdt,solusdt}`, `okx_perp_liquidations`,
  `binance_perp_liquidations`, legacy `bybit_perp_liquidations`; `OffloadLaneSpec`
  already supports it, `kalshi_crypto_quotes` uses 3), then a restart. Two hits in the
  8 days since 4 -> 1.
- **Curated wallet-flow dedup repair.** 49.7 % duplicate rows in
  `trades_replayable/source=hyperliquid/instrument=BTC|ETH|SOL`. Repair = dedupe on
  `trade_id` keeping the earliest `received_at`, after the re-emission fix (branch
  `claude/wallet-flow-reemit`) is merged and deployed. Rewrites curated data, hence owner.
  2026-12-21: after #114 about 1,800 repeat rows/day still arrived (overlap fills);
  run the repair only after the boundary fix (`claude/wallet-flow-boundary-dedup`)
  is deployed too, or it has to run twice.
- **What leaves G: before about 2027-01-05** (8 % red line; full about 2027-01-31).
  Candidates, cheapest first: ~474 GB of static non-plant folders (readers not checked;
  archive moves); prune research manifest snapshots (~23 GB, +0.3 GB/day); offload
  `limitless_books` (36.6 GB once, config + restart); start the curated cold tier
  (option B above, needs a STANDARDS change).
- **Cold-tier compression or capacity before about March 2027** (I:/J: full about
  2027-04-01, range 03-19..04-15). Cold raw is plain JSONL; samples compress 8-38x with
  zlib. Compress at offload (STANDARDS / layout change), stop keeping `clean/events.jsonl`
  in cold for promoted runs, or add capacity (money).
- **Guard for the shared base Python interpreter.** The runner runs on the per-user
  base Python 3.12 that broke on 2026-11-16 (6.0-6.4 h outage). Options: a check that the
  plant venv's base interpreter imports `encodings` before any Python installer/repair
  runs, or a private interpreter for the plant.
- **May an existing scheduled check run the read-only `health` CLI and alert?** Active
  alerting was declined on 2026-06-11; without it the 11-16 outage (heartbeat
  `running`, every launch failing) and the offload red are seen only when someone looks.
  Proposal: an existing scheduled check runs `health --format json` and pushes on
  error-tier findings; no new service.
- **42 corrupt 186-byte June funding parquet files** (`funding/.../instrument=BTCUSDT`,
  event dates 2026-06-19..06-23) are still present; likely debris of retried promotions
  (not verified). Delete or move out after checking sibling part files.
- **Legacy D: cold raw has no second copy** (126,260 market + 2,783 text runs,
  2026-06-08..09-13, 2.727 TB sized 2026-09-19; D: 7.3 % free). Mirror it to J:
  (pending since 2026-09-19) or accept single copy.
- **Mirror hash verification.** The I: -> J: mirror's SHA-256 `-Verify` last ran
  2026-09-19; the robocopy also copies `.offload_partial` staging (14 stale entries on
  J:). Schedule a periodic verify and exclude the staging dirs (script change).

- **DONE 2026-10-24 (option A, owner OK): DataPolygon V5-V7 (523.8 GiB, 294,338 files)
  moved to `I:/reference-data/`, SHA-256 verified both sides (0 mismatches), G: copies
  replaced by junctions, added to `pair-mirror-daily`; G: 667 GiB free. `hyperliquid_node`
  stays on G: (~30 study readers, written daily). B (curated cold tier) still worth
  designing by ~January 2027: at ~4.7 GiB/day G: is full again ~mid-March 2027.**
  *(Superseded by the 2026-12-18 audit: ~6.4 GB/day persistent, G: full ~2027-01-31;
  see the new items above.)* Original item:
- **G: headroom (2026-10-24 audit; 144 GiB free, ~4.7 GiB/day persistent, full ~late
  Nov).** Core lanes have no free-space floor. Options, cheapest first: (A) move static
  non-plant reference data off G: to the Deep pair I: (e.g. `G:/03-reference-data/
  DataPolygon.ioV5.0/V6.0/V7.0` = 524 GiB, `hyperliquid_node` 167 GiB, static since the
  AWS close) - frees months, no plant change, but repoint any reader first; (B) a curated
  cold tier: offload curated partitions older than N days to I: like raw (needs reader
  repointing + a STANDARDS change); (C) hot `min_age_days` 4 -> 3 frees ~40 GiB once,
  shortens the replay/re-promote window. Recommendation: A now, B designed before
  January.
- **Alt canary stage one activation (2026-10-13; controls on main, nothing launched).**
  The bounded controls exist (STANDARDS 4.18). Activation needs the owner to run the
  checklist in `docs/alt_canary_runbook.md`: prepare one control directory for
  GRAMUSDT, add `canary_control` to the three live lane rows, derive the pool cap
  (enabled + 3 + 2) in both runner scripts, fresh preflight, enable, `redeploy_runner.ps1
  -Apply`. Promotion for the canary sources stays disabled during the canary.
- **Bybit source-trial sizing (2026-10-08, proposal only; see
  `docs/evidence_trial_sizing.md`).** The immutable 3600 s lease cannot hold two
  1800 s segments plus the observed ~15 s gap, the 2 s prepare wait and two
  terminal reference/publication phases. Options: (A) a trial-scoped shorter
  segment for the Bybit depth lane (1740 s keeps ~70 s worst-case margin; 1500 s
  is comfortable), at the cost of that lane's ordinary run length during the
  trial; (B) one admitted segment per trial, slot 2 held as the spare for a
  rejected first claim; (C) a STANDARDS 4.16 contract change making the lease
  length slots x segment plus a fixed overhead allowance (not implemented).
  Any option still needs a fresh readiness check and an explicit activation
  scope. This entry creates no lease, flag or trial.

- ~~**Wallet-flow node backfill for the 2026-09-15..09-19 stall (2026-09-23 audit).**~~
  **DONE 2026-09-23 (owner OK: "Do tha back fill").** `--apply` with cold root I: and
  `--start 2026-09-15T00:00:00Z` wrote run `20260923_000338` (wallet 4 `0x091159a8...`,
  2,055 fills) and `20260923_000339` (wallet 1 `0x939f9503...`, 276 fills), both
  `replayable=True`, no findings. Re-run dry-run: wallet 4 missing 2,062 -> 7, wallet 1
  340 -> 64, `writable=0`; the 71 left are `deferred_recent` at each wallet's poller
  resume floor and would need `--no-poller-guard` (only sane with the poller stopped) -
  left alone. Still open for the fix side: why one wallet stalled 4 days while the lane
  kept running (the 09-14 stall was 20 days, also silent) - carried to the next audit.
  **ROOT-CAUSED 2026-10-06:** not a stall - the missing fills are TWAP slice fills,
  which `userFillsByTime` never returns (fix: poll `userTwapSliceFills`, see the
  2026-10-06 finding at the top).

- **Proposed next data-feasibility memo: official exchange rule changes
  (2026-09-10; owner requested this memo, not a new collector).** Assess whether
  a small, timestamped archive of margin/risk-limit, collateral-eligibility,
  and contract-status notices would add useful coverage beyond existing lanes.
  This remains **PARKED for collection** under the stabilize-current-set
  directive. Finish and verify the active normalized-tree transfer before any
  substantial new data work; do not interrupt it for this proposal.
  - First step: a bounded, read-only feasibility inventory of official Binance
    and Bybit sources. Count independent notices by category and affected
    contracts, grouping multiple contracts from the same announcement as one
    event. Check access, cadence, revisions, historical coverage, and gaps.
    Historical publication dates are not proof of when a notice was observable.
  - Proposed capture contract: source URL, immutable original payload and hash,
    first-seen receipt time, stated publication and effective times, revision
    history, affected contracts, old/new rules, and applicability to existing
    positions. Preserve uncertainty and missing fields; do not infer them.
  - Feasibility deliverable: a source matrix, independent-event counts, join
    coverage against existing market data, and a bounded request/storage budget.
    Decide whether the evidence supports a small pilot; do not prescribe a
    profitability verdict from collection quality or event counts alone.
  - Only after that review: propose any missing market coverage as a fixed,
    small instrument panel, with historical membership recorded. No blanket
    altcoin tick expansion, subscriptions, paid data, or live configuration
    changes are authorized by this memo. Research designs/results stay in the
    private research workspace, outside this public collection repository.
  - Example official source: [Bybit risk-limit adjustment, 2026-09-04](https://announcements.bybit.com/en/article/risk-limit-adjustment-for-selected-perpetual-contracts-avaxusdt-xlmusdt-sep-4-2026--art453915b9e8fd/).
- **DO NOT run `scripts/redeploy_runner.ps1` from `main` before the pid-identity
  guard PR is merged (incident 2026-09-10 13:48 local).** The elevated redeploy
  read `ops-runner.lock`, which named pid 1668, and ran `Stop-Process -Force` on it
  without checking what the pid was. Windows had reused 1668 for a critical
  `svchost.exe`; the kernel bugchecked `CRITICAL_PROCESS_DIED (0xEF)` (minidump:
  terminated svchost.exe 1668, terminator powershell.exe 25208 = the script,
  started 4 s earlier). The plant came back at boot (13:49:36, runner on `main`
  `c041c4e`, so STANDARDS v12 is now fully deployed) and no data was lost beyond
  the reboot gap. `job_runs.jsonl` shows the runner alive 35 s before the kill,
  so the lock's pid did not match the live runner - WHY the lock named a wrong pid
  is not established (the runner has guarded its own locks against recycled pids
  since 2026-06-11; the script never did). Fix on `fix/redeploy-stale-pid-guard`:
  nothing is killed unless it is a plant python (repo path or `crypto_collector`
  in the command line); children are re-verified; a non-plant pid is reported
  and left alone; an unreadable (other-principal) python or a CIM miss with a
  live pid refuses instead of guessing. Hygiene test pins the gating form;
  harness-verified non-elevated against self-spawned processes. Owner:
  merge, then redeploys are safe again. Nothing needs a redeploy right now.
- **`normalized/{market,trades}` retention - the G: headroom lever (measured
  2026-09-10, open item 2).** Full walk of `G:\market_archive\normalized`:
  `market` (depth) **197.6 GB / 11.33 M files**, `trades` **31.7 GB / 4.07 M
  files**, `funding` 1 file; **229 GB / 15.4 M files total**. It was 83.2 GB on
  07-12, so the tree grows **~2.4 GB and ~165 k files per day**. G: is at
  **136 GB free** (468 GB on 07-12; 30 GB of that went to the curated repair) -
  at this burn the normalized tree alone consumes the remaining headroom in
  under two months, before raw and curated growth. Facts that frame the
  options: (a) **nothing in the plant consumes this tree's data** (correction
  2026-09-10 17:40: the `research-manifest` job walks it for per-day file
  counts and `cleanup` scans it for zero-byte parquet - both tolerate an empty
  tree; both walks had a listing-then-stat race that the move exposed - the
  manifest errored every 15 min from 17:30 - fixed in the manifest-tolerance
  PR, which needs the NEXT runner restart to take effect, see the new redeploy
  item below) - `cli.py` only
  writes it (`_resolve_normalized_root`); curation runs raw -> replay ->
  curated, the manifest lists curated only, and both studies to date read
  curated; (b) it is unmanaged by design today - `archive-offload` is
  raw-only and `cleanup` removes only `zero_byte_parquet` (STANDARDS section 7:
  "retained indefinitely"); (c) **20 enabled lanes still write it** (9 depth,
  7 WebSocket trades, 4 liquidation lanes) while 9 already run with
  `normalized_parquet: false` (Binance spot trades x2, the 6 Binance REST
  lanes, wallet-flow) and text is opt-in - the plant has run half its lanes
  without the layer since June with no consumer noticing; (d) the June
  precedent: 555 GB / 45 M files of normalized partitions were verify-moved
  G: -> `D:\market_archive_cold` with a detached `robocopy /MOV` (06-24,
  0 failures); D: has 782 GB free today. **Proposal (recommended, in this
  order; none of it deletes data):** (1) *stop the bleed* - set
  `normalized_parquet: false` on the 20 lanes in `ops.live.local.json` (+ the
  example config) and redeploy; reversible per lane, zero effect on raw or
  curated; (2) *recover the 229 GB* - detached `robocopy /MOV` of
  `normalized/{market,trades}` to `D:\market_archive_cold\normalized\`, same
  recipe and verification as June, G: back to ~365 GB free; (3) *contract* -
  STANDARDS section 2.2 becomes "optional per lane, default off; hot-path
  layer retired 2026-09; history on the cold tier" and section 7 says so,
  `STANDARDS_VERSION` 13 (docs PR after the decision). Alternatives the owner
  may prefer instead of (2): keep the tree on G: (buys nothing), or delete it
  (no in-plant data consumer; unknown external readers - the owner's call, not
  proposed). Alternative to (1): a `normalized_days` retention job (code) -
  more machinery to keep a layer nothing reads. What Claude does on OK: the
  config edit + example-config PR + STANDARDS PR; the redeploy and the
  robocopy launch are the owner's (elevated, and a state change).
  *2026-09-10 15:00: owner approved step 1 - `normalized_parquet: false` set on
  all 21 collector lanes in `ops.live.local.json` (backup
  `.bak-20260910-normalized-off`) and in the example config; STANDARDS 2.2
  retired (v13) in the same PR. LIVE since the 15:06 redeploy - no normalized
  file written after 15:06:02 (verified 16:58).*
  *Step 2 DONE 2026-09-11 00:12 local (owner: "Do it", 17:06; launched detached
  from Claude's non-elevated session after a 155-file probe move proved the
  permissions): `market` 11,346,201 files / 197.9 GB in 5 h 06 min, `trades`
  4,085,440 files / 31.7 GB in 1 h 53 min, **FAILED 0 on both**, 0 files left on
  G: (robocopy /MOVE removed the source directories too; `G:\market_archive\
  normalized` now holds only the June `binary_options` leftover and `funding`).
  Logs `ops/robocopy-normalized-{market,trades}-20260910.log`, marker
  `ops/robocopy-normalized-20260910.done.json`. **G: 131 -> 391 GB free** (more
  than the 229 GB logical size: 15 M small files gave back their cluster slack);
  D: 491 GB free. Side effect: the in-process `research-manifest` job errored 7
  times on files vanishing under its walk (see the redeploy item below; fix on
  `main`). The recipe that ran, kept for the next such move:*
  ```powershell
  Start-Process robocopy -WindowStyle Hidden -ArgumentList 'G:\market_archive\normalized\market','D:\market_archive_cold\normalized\market','/MOVE','/E','/COPY:DAT','/DCOPY:T','/R:1','/W:1','/MT:8','/NP','/NFL','/NDL','/LOG:G:\market_archive\ops\robocopy-normalized-market-20260910.log'
  ```
  *then the same with `trades` and its own log. Verify `FAILED : 0` in each
  summary and that the source is gone.*
- **Next elevated redeploy (no urgency, bundle with the next real need):** the
  manifest/cleanup walk-tolerance fix runs IN-PROCESS in the runner, so until a
  restart the live `research-manifest` job errors once per 15 min while a move
  or offload deletes files under it (harmless: nothing else fails, the manifest
  just does not refresh during the 2026-09-10 normalized move). After the
  restart: `research-manifest` `error_count` stops growing.
- ~~**Next elevated redeploy — owner checklist**~~ **DONE 2026-09-10 15:06 local,
  verified 16:58:** `redeploy_runner.ps1` (guarded, `main` >= `5b6f440`) wrote its
  relaunch marker to `runner.log` at 15:06:08; the new runner (pid 10432, python,
  started 15:06:08, lock `created_at` 13:06:09Z) has a fresh heartbeat, all 31
  worker lanes running under it, 0 job errors. **Normalized writes stopped:** the
  newest file under `normalized/{market,trades}` is stamped 15:06:02 (the old
  runner's last flush), nothing since -> step 2 of the normalized item is
  unblocked. **OKX 1 h gate live:** the first post-redeploy day-run
  (`okx_perp_liquidations/20260910_130610`) quarantined 57 `stale_or_clock_skew`
  rows in its first 1 h 50 min, ALL later than 3600 s (min 3667 s, max 4443 s),
  none in 900..3600 s - so the venue's tail runs past 1 h too; those rows stay
  quarantined by design (raw keeps them). Kept below for the record:
  The 09-08 checklist is done (redeploys 09-08/09-09, the 09-10 boot).
  Pending config in `ops.live.local.json` (backup
  `ops.live.local.json.bak-20260910-normalized-off`): `normalized_parquet: false`
  on all 21 collector lanes and `max_delay_ms: 3600000` on `okx-swap-liquidations`
  (owner decisions 2026-09-10). Before running: `main` must be at or past
  `9c9204d` (#74, pid-identity guard) - check `Test-PlantProcess` exists in
  `scripts/redeploy_runner.ps1`. After `scripts/redeploy_runner.ps1` (elevated,
  at the PC): (1) the script prints `Lock names runner pid=... ` followed by a
  kill of a python, never of anything else, then `Redeploy OK`; (2) lock pid ==
  a live plant python, heartbeat advancing, 37 slots; (3) no new files under
  `G:\market_archive\normalized\{market,trades}` after the restart (newest
  mtime stays at the restart time) - then the robocopy move (Decision queue
  item above, step 2) can start; (4) the next OKX liquidation day-run's
  `quarantine/events.jsonl` no longer collects `stale_or_clock_skew` rows for
  15 min..1 h lags.
- **OKX liquidation lane: replay verdict is wrong for this feed (2026-09-09).**
  The first full OKX day-run (`okx_perp_liquidations/20260908_002925`, 11,564
  rows, 340 swap products) scores `replayable: false` with
  `non_monotonic_event_time` (1,744) and `excessive_clock_skew` (186 rows > 60 s,
  max 897 s), while the three per-symbol Bybit day-runs pass. Diagnosis from the
  raw rows (read-only): (a) the lane is scored by the *trades stream* replayer,
  whose GLOBAL event-time monotonicity is meaningless for a channel that
  interleaves 340 instruments — the same lesson as the multi-wallet wallet-flow
  scorer (v9) and the per-product OI ordering (v11); (b) even per product there
  are 691 backward steps across 71 products, and 186 rows arrive 60 s–15 min
  after their `exchange_time`, concentrated in illiquid alt swaps (SOPH 82,
  CP 21, CNPY 10) and NOT clustered in time — so this is OKX's own delayed /
  batched delivery of `liquidation-orders` details (one push carries details
  whose `ts` spread up to 246 s), not a reconnect replay or a capture defect.
  Receipt delay is otherwise tight (p50 1.2 s, p90 2.4 s). BTC-USDT-SWAP: 407
  rows, in order. **Proposal (STANDARDS change → owner):** score the
  `liquidations` channel with a liquidation-aware verdict — per-product
  ordering, venue delivery lag recorded as a non-gating finding
  (`delayed_delivery_count`, threshold per venue, OKX 15 min) instead of
  `excessive_clock_skew`, structural validity as the gate; document in the
  liquidations section that OKX details are venue-delayed and that
  `received_at` is the availability clock for research. STANDARDS_VERSION bump
  (v12). Until then the lane is capture-complete but not research-ready by the
  current label; raw is untouched.
  *2026-09-10: PR open on `feat/liquidation-replay-v12` implementing exactly
  this - `replay_liquidations_run` (STANDARDS 4.10), the three liquidation
  collectors wired to it, `backfill-trades-replay --liquidations` for the
  re-score, `STANDARDS_VERSION = 12`, 11 tests. Owner decisions: (1) merge
  (contract change); (2) after redeploy, re-score the OKX history with
  `backfill-trades-replay --liquidations --overwrite --source-root
  <raw>/okx_perp_liquidations --min-age-hours 24 --max-age-hours 720` (the
  default 24 h window silently skips older runs; labels only - the lanes are
  raw-only, nothing is promoted or deleted); (3) **the live gate censors the
  OKX tail**: `max_delay_ms` = 900 s quarantined 307 rows of the 09-08 run as
  `stale_or_clock_skew` (more than the 186 late rows that reached clean), so
  details delivered > 15 min late never reach `clean/`. Raising the OKX lane's
  `max_delay_ms` (e.g. 3600000) is a data-contract call for the owner; until
  then research on this lane knows the lag distribution is truncated at 15
  min. /code-review on the PR found (1)-(3); a 1 s `received_at` tolerance was
  added so a host clock correction cannot fail a whole day-run. Merged !=
  deployed: collectors pick up the scorer at the next runner restart.*
  *2026-09-10 14:40: DONE - #72 merged, deployed by the 13:49 reboot, and the
  hot OKX history re-scored (`--liquidations --overwrite --max-age-hours 720`):
  24 hot runs scanned, 23 scored (19 had no summary at all - the 7200 s-kill
  era runs of 09-06/07 and the two runs ended by the 09-09 redeploy and the
  09-10 crash - and 4 pre-v12 summaries replaced), all 23 replayable, only the
  live run skipped, 0 failures. `docs/lanes.md` OKX lane -> B. Owner decided
  2026-09-10 15:00: `max_delay_ms: 3600000` on the OKX lane (both configs, v13),
  live since the 15:06 redeploy (57 rows > 1 h late quarantined in the first
  1 h 50 min - the venue tail runs past 1 h, by design left in quarantine); cold-tier
  runs from 08-25..09-05 keep their pre-v12 summaries (re-score there is a
  read of the cold tier, not proposed).*
- **Text-capture P2 probes (from the 2026-07-16 feasibility doc — see
  `docs/text_source_p2_feasibility.md` §7; none urgent, no rationale here per
  the public-safe contract).** Four calls: (1) approve the 72 h keyless
  official-sources P0 probe ($0, no accounts — GitHub releases Atom+API,
  3-5 Discourse governance forums, Snapshot GraphQL, project-blog feeds;
  recommended yes); (2) Farcaster read-path unlock — free hosted-API
  account+key for the probe (recommended) vs dedicated ~2 TB node hardware
  vs defer (no public keyless endpoint exists); (3) YouTube storage-rule
  posture before any key/probe (30-day refresh-or-delete vs indefinite
  accrual; recommended default = keyless-feed-metadata-only or defer —
  transcript text of third-party videos has no permitted path); (4) X —
  acknowledge the standing NO-GO at current terms (pay-per-read, no free
  read tier, 24 h deletion propagation; corrects the 2026-07-12 local-doc
  access summary). Probes run only on explicit OK.
- **D:\market_archive legacy history** — retention vs. merge (open item 1 above).
  Owner deferred 2026-06-11: stays read-only until research needs pre-cutover dates.
- **2026-06-13 modelling data-collection handoff (strategy-sensitive — ALL
  specifics in the gitignored local request doc).** A read-only, re-fetchable
  historical backfill feeding a frozen modelling study. Triaged: prior coverage
  was short, so a backfill was warranted; manager built + validated the pipeline
  (autonomous zone: re-fetchable public data, no money, no live lane, no auth).
  Owner nod was wanted only on the full pull's scale. Source, fields, volumes,
  and every other specific stay in the local doc — not here.
- **Historical curated duplicates (2026-06-12 audit residue).** Until the audit
  fixes deploy+age in, curated data carries known duplicates: kraken trades (up to
  ~50 subscribe-replay prints per segment boundary since the lane went live),
  coinbase trades (one `last_match` per boundary), and possibly binance perp
  aggTrades (crash-window re-fetches). Options: (a) document + dedupe by
  `(product, trade_id)` at read time in research consumers, or (b) re-promote the
  affected lanes from raw on the fixed code (touches curated data — owner call).
  New capture is clean once the fix PR deploys.
- **Repair the truncated curated runs (2026-09-07 audit, finding 1).** About a
  third of promoted runs on all 21 trades/depth lanes and the wallet-flow lane
  since June carry a partial row set (the hourly scorer scored the live
  segment; per-lane counts in the audit stamp; 7.5 % of wallet-flow fills
  missing). Raw is intact on hot and cold tiers, so the rows are recoverable.
  Options: (a) build a `repromote-short-runs` tool that finds index rows with
  `promoted_rows` below the run's clean row count, removes that run's curated
  rows, re-promotes from raw (hot or cold) and rewrites the index row —
  touches curated data, hence owner-gated; recommended, wallet-flow lane first
  (it is the §4.7 prospective evidence); (b) leave history as is and document
  the truncation for consumers. Either way the bleeding stops only when a
  minimum-age floor reaches ALL scorers: PR #54 covers trades + text, the two
  depth scorers (`backfill-replay`, `backfill-stream-depth`) still need it
  (comment on #54). *Status 2026-09-08: trades + text + wallet-flow truncation
  stopped at the 00:29Z redeploy (0 short runs since); depth lanes still
  truncating ~40 % of runs until PR #58 (merged) deploys.* **DECIDED 2026-09-08:
  option (a) — build the re-promote tool.** Tool merged as PR #63 (2026-09-08;
  `repromote-short-runs` CLI, dry-run by default, `--apply` per lane after the
  owner reads the dry-run report). **Wallet-flow lane REPAIRED 2026-09-08
  13:51Z (owner-approved apply):** 229 runs re-promoted from raw (177 from the
  cold tier), 20,079 partial rows replaced by 38,495, 0 failures; the lane's
  curated total is now 251,733 of 251,848 raw fills (99.95 %, was 92.5 %).
  Two runs still short: `20260908_001139` (summary was scored on the live
  prefix; re-scored with `--wallet-flow --overwrite` the same hour, repairable
  on the next pass) and `20260904_124639` (moved to cold by the offload job
  during the 13-min scan — the race PR #65 fixes; repairable on the next pass).
  **All ten trades lanes REPAIRED 2026-09-08 18:24–20:27 local (owner-approved
  after the read-only inventory):** 11,272 runs re-promoted (10,751 from the
  cold tier), 109.9 M partial rows replaced by 197.4 M, 0 failures; 79 runs whose
  current summaries are not replayable had 387,900 partial rows removed; 41 runs
  with prefix-scored summaries re-scored on the full segment (39 replayable, 2
  not) and picked up by a second pass. Verified against raw: every trades lane
  at 99.93–99.99 % of its raw rows (786.4 M of 786.7 M dataset-wide), part-files
  still run-pure. Narrative in `docs/HISTORY.md` 2026-09-08. **All ten depth
  lanes REPAIRED 2026-09-09 22:52 → 2026-09-10 09:07 local (owner-approved after
  Codex's read-only inventory; 36 prefix-scored summaries re-scored first):**
  12,684 runs re-promoted (12,009 from the cold tier), 186.9 M partial rows
  replaced by 337.1 M, 2 not-replayable partial runs removed, 0 failures, 0
  skips. Verified against raw: every depth lane at 99.99–100 % (1,148.7 M of
  1,148.8 M rows), 12 near-threshold runs remain short by a few rows, part-files
  run-pure (0 shared in 51,121). **The curated tier is complete again on all 21
  trades/depth lanes; this item is CLOSED.** Residue: G: fell to 138 GB free
  after absorbing ~30 GB of repaired parquet — open item 2 (normalized-tree
  retention) is now the headroom lever.
- **350 torn curated part-files from the June G:-full week (found 2026-09-08 by
  the post-repair integrity scan of all 51,593 `trades_replayable` part-files).**
  Every one is 176–643 bytes (Parquet header, no footer — a promoter flush that
  died when the disk hit 0 bytes), mtime 2026-06-19 (199 files), 06-21 (16),
  06-22 (64), 06-23 (71); 75.7 KB in total, spread over all seven sources
  (okx 86, bybit 63, mexc 52, binance 43, coinbase 38, kraken 38,
  binance-futures 30). They
  hold no readable rows, but any reader that opens a whole partition with a
  pyarrow dataset scan fails on them (`Parquet magic bytes not found`). The
  promoter writes its index row only after a successful flush, so the runs
  these belonged to were never indexed and were re-promoted whole on a later
  pass — the files are pure debris. The repair tool leaves unreadable files
  alone by design. **DECIDED + DONE 2026-09-08 (owner approved the deletion):**
  each of the 350 files was re-checked (< 2 KB and no readable Parquet metadata)
  and removed — 350 deleted, 75,701 bytes, 0 skipped. **Re-scan 2026-09-09
  22:17 (run by the parallel Codex session): 51,936 part-files, 0 corrupt, 0
  shared-run files, 795,994,667 rows.** Coordination note: the owner had also
  approved a *reversible* quarantine of the same files to Codex, which prepared
  (but had not run) a move-to-quarantine script; the files were already deleted
  by then, so that script is moot — two agents, one owner, two approvals for one
  action. Follow-up idea: make the integrity scan a `health` finding so torn
  part-files surface within a day instead of at the next repair.

Decided 2026-09-08 (recorded, closed):
- **Liquidation raw dirs get `age_only` offload rows.** Owner approved 2026-09-08;
  rows for `bybit_perp_liquidations_{btcusdt,ethusdt,solusdt}`,
  `okx_perp_liquidations` and the legacy shared `bybit_perp_liquidations` added
  to `ops.live.local.json` (backup `.bak-20260908-liq-offload`) and to
  `ops.live.example.json`; `binance_perp_liquidations` already had one. Runs
  older than 4 days move to the cold tier from the first offload pass after the
  next redeploy.
- **`raw/market/mock/` test debris deleted.** Owner approved 2026-09-08 after
  PR #59 (hermetic test roots) merged: 72 run dirs / 56.7 KB removed; the
  standing `unconfigured_lane:mock` offload warning clears at the next pass.
- **5.8 GB heartbeat-history backlog: delete after the redeploy.** Owner chose
  option (a) 2026-09-08; the action rides the redeploy checklist above (the file
  only becomes `heartbeat_history.1.jsonl` once the rotation code is running).
- **Truncated curated history: build the re-promote tool** (see the ACTIVE
  entry above; the per-lane apply remains gated).
- **Merge #54/#55/#56 then redeploy — DONE.** Owner approved the merges 09-07
  (squash-merged 17:01–17:03Z; one trivial ROADMAP conflict on #54 resolved in
  a worktree) and ran the elevated redeploy 2026-09-08 00:29Z on `50f44d7`.
  Verification in the 09-08 deploy note above: liquidation kills gone, per-symbol
  dirs live, OI curated dataset filling, trades truncation stopped.
- **Options-IV cutover step (4) — DONE.** `BinanceIV Collect History` and
  `BinanceIV Collect Deribit` disabled 2026-09-08 (all V1 tasks now Disabled);
  the plant's `binance-options-chain-snapshot` + `deribit-options-snapshot`
  lanes are the sole options collectors. Step (5) — repoint the V1
  surface-history builder at the archive — stays V1-side (that repo's
  `NEXT_STEP.md`). Cadence option unchanged: a 2-min Binance chain is one
  `interval_seconds` edit (~1 GB/day raw).

Decided 2026-08-01 (implemented locally; elevated restart pending):
- **Aged unaccounted runs: quarantine-preserve plus durable backstop.** The owner
  asked to fix the plant health warning. All 17,809 aged unaccounted runs were
  classified with bounded diagnostics and 0 failures; no raw data was deleted.
  The live offload report is now at 0 stuck. The offloader now performs the same
  preserve-first classification automatically after the full offload-age window,
  then relies on the existing byte-verified cold move. The same audit found and
  fixed oldest-deadline fairness for the serialized maintenance slot.

Decided 2026-07-13 (recorded; build ACTIVE — see open item 15):
- **2026-07-12 modelling collection request: APPROVED at P1 scope, native
  public lanes.** (Request rationale stays in the gitignored local doc; the
  approved capture surface itself is public by design.) Owner decisions
  resolved: (1) GO on a low-volume raw-text capture lane family — fixed-list
  crypto subreddits + crypto news RSS; (2) source set = P1 only for now (the
  P2 aggregator/protocol sources are deferred, revisit only with a passing
  probe; P3 stays OFF); (3) placement = **native public-repo lanes** (Limitless
  precedent: local-only artifacts drift outside CI/review/hygiene gates);
  (4) the optional P2 API key sign-up is moot for now. Probe-first shop rule
  applies: a 24-72 h scratch feed-reality probe precedes any lane code.

Decided 2026-06-17 (recorded, closed):
- **Kalshi collection TURNED OFF (the G:-full root cause).** The `normalized`
  blind spot (Kalshi binary_options = 624 GB / 53.6 M files / 112,692 per-strike
  partitions, growing ~60 GB/day = ~4x its raw, unmanaged by both offload and
  cleanup) filled the shared 1.9 TB G: to 0 bytes and wedged the runner for ~1 h.
  Owner chose to **disable Kalshi** rather than build a normalized-offload +
  fix the per-strike partitioning (both PRs now unnecessary): both Kalshi jobs
  `enabled:false` in `ops.live.local.json`, runner redeployed (pid 42916). Stops
  ~78% of plant write volume. **Existing 611 GB normalized is being preserved to
  `D:\market_archive_cold` (not deleted)** — `robocopy /MINAGE:3` move in flight;
  final last-3-days sweep pending now that writes stopped. REVERSIBLE: re-enable
  the lanes to resume (ideally only after fixing the partitioning so the data is
  usable). Kalshi *raw* stays the re-normalizable source on D:. NOTE: did NOT edit
  the committed `ops.live.example.json` (template keeps Kalshi as a documented
  capability); the live state lives in the gitignored local config + this entry.
Decided 2026-06-13 (recorded, closed):
- **Kalshi raw retention at continuous volume: option (b) — per-lane
  `min_age_days: 3` override on the Kalshi lane** inside the single
  archive-offload job (job default stays 14 for the indexed lanes; Kalshi is
  `age_only` because its curation is inline, so nothing downstream needs the
  raw hot). Cuts G: steady-state raw-in-flight from ~530 GB to ~355 GB
  (~190 GB headroom vs ~548 GB free). D: inflow is unchanged (~38 GB/day,
  ~6-month horizon) — the delete-or-compress question returns when D: passes
  ~50%. Code + config; **deploys at the next runner restart**. First pass
  drains a ~1,500-run burst-era backlog at the 200-runs/hour limit (~8 h,
  verify-staged). Review note: the first cut used a second offload job, which
  the /code-review pass killed — every offload job warns `unconfigured_lane`
  for raw dirs it doesn't own, so overlapping jobs are permanent warn-noise; a
  repo-hygiene test now pins "each lane appears in at most one offload job".
  A daily scheduled check watches the rotation until proven.
- **2026-06-13 modelling-side collection request — all four items closed**
  (strategy-sensitive venue — details in the gitignored local request doc):
  (i) a perishable local-only capture lane was approved as a **local-only
  artifact**, deployed 2026-06-12 ~23:42 UTC, and converted to a SYSTEM task
  2026-06-13 ~00:53 UTC (boot-resilient; verified 3.2 s max capture gap across
  the conversion). (ii) A strategy-sensitive historical backfill (read-only,
  re-fetchable) completed to the **D: cold tier** with a breadcrumb in the G:
  tree; a recurring task was declined 2026-06-13 then **REVERSED 2026-06-14 —
  owner now wants the live collector**, re-registered as a dedicated
  forward-collector scheduled task (now SYSTEM / boot-resilient). All source,
  field, and volume detail stays in the gitignored local doc — not here.
  (iii) was already satisfied by live capture; (iv) moot after the continuous
  Kalshi switch.

Decided 2026-06-11 (recorded, closed):
- Incident-fix PR #17 merged + deployed same day; kalshi re-enabled as pool jobs,
  `score-stream-depth` limit restored to 50, runner verified stable.
- Housekeeping deletions executed (bak configs, screenshots, `.tmp_research/`,
  all merged remote branches — origin now carries `main` only).
- Active alerting for blocking health findings: **declined** — the session-start
  audit ritual's ~3-day detection latency is accepted.
- Baseline-audit completion (open item 0): **approved** for the next session,
  slim design; the deferred PR #17 review pass folds into its ops-runner pass.
- **Per-symbol source dirs for the OI and Bybit liquidation lanes (2026-09-02) —
  IMPLEMENTED as option (a) in PR #54 (`source_suffix` on all six lanes, OI chain
  + offload rows + manifest parser follow; effective at the next redeploy).**
  The three `binance-*-open-interest` lanes and the three `bybit-*-liquidations`
  lanes write into one `<source>/<YYYYMMDD_HHMMSS>/` run dir whenever their
  segments start in the same second — systematic after a restart, because the
  segments stay synchronized — so 9 of the 12 post-restart OI runs are
  mixed-symbol and non-replayable, and the PR #54 OI curated chain would promote
  nothing from them. Options: (a) set `source_suffix` per lane in both configs
  (`binance_perp_open_interest_{btcusdt,ethusdt,solusdt}`,
  `bybit_perp_liquidations_{...}`), the per-instrument mechanism STANDARDS §2.1
  already documents; a layout change for those lanes, so the PR #54 OI
  promote/quarantine/score jobs, the offload lane rows and the research-manifest
  lane parser must follow, and the per-source `_collector_state.json` resume
  state stops being shared between symbols; (b) make `prepare_run_paths`
  collision-proof (suffix on an existing dir) — code-only, but it changes the
  run-dir naming contract in STANDARDS §2.1. Recommendation: (a), then redeploy.
  Owner-gated (layout + config + redeploy).

## Environmental constraints (verified, not bugs)

- **Binance USDT-M futures websocket is blocked from this location** — `fstream` acks
  SUBSCRIBE but streams zero frames (even `markPrice@1s`); spot WS and `fapi` REST are
  fine. Hence the REST-polling perp lanes. Re-test before assuming it changed.
- **Coinbase BTC-USDC is delisted** — do not re-add those lanes.
- **Non-elevated sessions** can't read the SYSTEM task's arguments, other users'
  process command lines, or create `Global\` mutexes. The live boot task
  (`CryptoMarketDataPlant`, SYSTEM, `PT0S`) is invisible to non-elevated `schtasks`.
- Plant `.ps1` scripts must stay **ASCII-only** (UTF-8-no-BOM + PowerShell 5.1
  misdecodes em-dashes into string-terminating curly quotes). Parse-check after edits.

## Portfolio coverage (cross-repo)

BTC derivatives/market-data coverage is split across repos by design:

| Slice | Owner |
| --- | --- |
| Spot order books + trades (6 venues), linear perps (Bybit, OKX, Binance-via-REST), Binance funding | **this plant** |
| Kalshi crypto binary-option quotes | **this plant** |
| Options chain + Deribit snapshots (Binance `eapi` BTC+ETH 15-min, ~2-min in V1's earliest weeks; Deribit BTC+ETH 5-min) | **this plant** (raw-only lanes, STANDARDS §4.9; reassigned from `G:\Binance_IV_V1` 2026-08-29 — pre-cutover history stays frozen there; IV research/surface derivation stays in that repo) |
| CME futures | out of scope (paid data) |

## Retired (not candidates)

- **Kalshi near-expiry burst sampling (modelling-side request, 2026-06-11)** —
  REJECTED by the owner 2026-06-11: the live lane already samples every ~9 s
  per market (close to the requested 5-10 s), and settlement outcomes can be
  downloaded from the API directly, so the backtest does not depend on captured
  quotes at close. Response recorded in the local request doc.
- **`Crypto_L3 collection`** — retired 2026-06-09, tree archived to
  `G:\04-archive\Crypto_L3 collection`, scheduled tasks removed. Any feed it had
  that's still wanted gets built as a native lane here instead.
- **Deribit perps** — dropped from the instrument-expansion plan (options-side
  Deribit data was covered by `Binance_IV_V1`; since 2026-08-29 by the §4.9
  `deribit-options-snapshot` lane here, which also captures future book
  summaries).

---

## Manager protocol

- Plans, decisions, and dated checks live **here**, not in chat history or agent
  memory. Memory holds pointers; this file holds the plan.
- Every session that changes scope, completes an item, or makes a decision updates
  this file in the same change.
- At session start: check the dated table above and flag anything due.
- Completed work moves to [`docs/HISTORY.md`](docs/HISTORY.md) with its root-cause
  narrative; this file stays short and forward-looking.
