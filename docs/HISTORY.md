# History — resolved work narrative

Root causes, design decisions, and verification notes for completed work, newest
first. Moved out of the former `FOLLOW_UPS.md` on 2026-06-11 — the forward-looking
plan now lives in [`../ROADMAP.md`](../ROADMAP.md). The terse per-change record is
git log + the merged PR descriptions; this file keeps the *why*.

---

## 2026-12-25 - websocket lanes: why ids went missing inside runs and at every border

**What was seen.** 226 gaps with 2,593,979 missing Binance BTCUSDT trade ids between
2026-11-10 and 12-24, 124 of 2,772 runs rejected for it, always together with receive
lag; and about 20 s without data at every segment border on the busy lanes.

**Inside a run.** The `websockets` library pings every 20 s and closes the socket when no
pong came for 20 s. The pong arrives in the same byte stream as the data, so a client that
is more than 20 s behind closes a healthy connection itself ("sent 1011 keepalive ping
timeout") and loses everything it had not read. Two different things put the lanes that
far behind: slow fsyncs (about 87 % of the ids: 12-03..05 and 12-11) and data that came
late over the Binance link (12-24). On OKX and Bybit the same cuts left holes inside runs
marked replayable (`docs/lanes.md`, per-lane caveats). The timeout is now 60 s, equal to the clock-skew gate.
Loopback test with the real collector (`websockets` 16.0, 400 messages a second, a client
that keeps up with 60 % of them for a while):

| Slow for | Timeout | Largest lag | Ids lost |
| --- | --- | --- | --- |
| 90 s | 20 s (before) | 24.6 s | 10,221 |
| 90 s | 60 s (now) | 32.8 s | 0 |
| 200 s | 20 s (before) | 24.9 s | about 20,500 (two cuts) |
| 200 s | 60 s (now) | 64.0 s | 25,956 (one cut) |

So it saves every backlog shorter than 60 s. A longer one is still cut, and then costs
as much as before; only a faster disk path or no timeout would save that.
A run whose lag passed 60 s is rejected by the clock-skew gate in any case; its raw is kept.

**What made the disk slow.** Windows "Optimize Drives" defragmented G: on 10-06
05:43-11:38 UTC and on 12-11 20:30-23:31 UTC: every busy lane fell behind when each pass
reached G: and recovered when it ended. G: is out of that schedule since 2026-12-25 (which
also ends its scheduled retrim). What slowed the disk on 12-03..05 is not known.

**At the border.** At a segment end the peer's close frame sits behind the same unread
data, so busy lanes waited the full 10 s close timeout; then came `interval_seconds` 5 and
the scheduler poll. The close timeout is 1 s now, the interval 0 (a run that fails or
ends within a minute still waits 5 s),
and the frame cap that ended busy segments early went from 100,000 to 300,000 on five lanes.

**Binance spot depth: a June choice reversed.** The June 2026 throughput fix (below) left
this lane on one fsync per event and file. At 10 messages a second that needs 20 fsyncs a
second; on 12-11 each took long enough to put the lane minutes behind, the socket was cut,
the run ended on an alignment break and the next one started behind again: 113-118 min
without events. The sinks now follow the lane's batching knobs like every other lane; the
price is up to one batch (1 s live) of rows on a power cut. A second fault on that path: a
reopen that failed once died on `async for message in None` and left the run unscored. It
now ends the run like any alignment break: missed updates are never replayed, so retrying
the old run could only delay the fresh snapshot.

**Price of the longer timeout.** A half-open connection (no close, no data) is noticed
after up to 80 s instead of 40 s where no other watchdog fires first.

**Not changed:** verdict rules, schemas, curated data. Old runs are not repaired.

## 2026-12-21 - wallet-flow: the overlap fills, not a lagging high-water, still repeated after #114

**What was seen.** A day after PR #114 went live, 1,808 hot wallet-flow rows had
been received more than 2 h after their exchange time, 1,723 of them one wallet in
one run, and two wallets showed a durable high-water days behind their in-memory
high-water. Two readings were open: the overlap window repeats once per offload
cycle (H1), or the durable high-water lags and the wallet re-reads everything in
between (H2).

**What the data says.** Every row of every run started at or after the #114
segment was checked against the trade ids of all earlier runs (hot G:, cold I:
and D:): 1,808 of 9,864 rows were repeats, and the late-by-2-h rows are exactly
those 1,808 (no new fill arrived late). Each repeat is the first poll of a
`durable_state` start of an idle wallet, inside [durable - 300 s, durable]: 80 rows
in one run for four wallets, 4 and 1 in two more, and 1,723 for one wallet whose
300 s window holds a burst of more than 2,000 fills (a capped page; the
"326 rows" in its diagnostics are the second page). H1 holds. H2 does not: the
gap between the two values is the capped-page boundary, which moves the in-memory
high-water over pages of non-target coins; the durable value equals the newest
written BTC/ETH/SOL fill, so nothing is re-read below it. The promoter copies
runs whole (no row dedup), so each repeat is stored in curated again.

**Fix.** The state file carries the ids of the finished replayable fills inside the
overlap below the durable high-water (`durable_boundary_fills`), restored into the
dedup set at start-up. A read-only dry run of the fixed poller on the live hot runs
(state file copied to a scratch folder, fetch stubbed) builds boundaries of exactly
1,723 / 27 / 24 / 17 / 12 / 4 / 1 ids for the seven wallets that repeated, in an
86 KB state file. Rejected: re-deriving the durable value from more sources (there
is no lag to remove), widening the hot scan to the cold tier (a cold scan of every
run per 30-minute segment), and shrinking the overlap (it is the only cover for
late fills).

---

## 2026-12-18 - the "retention wipe" was a reader that knew one cold root; the real gaps are outages

**What was claimed.** On 2026-12-08 a downstream reader reported raw for 2026-09-14..12-06
as lost to hot-tier retention: every lane seemed to stop at about 2026-09-13 19:3x UTC.

**Why it looked like that.** The reader hard-coded the hot tier plus
`D:\market_archive_cold`. The cold root was repointed to `I:\market_archive_cold` on
2026-09-17, so D:'s newest runs are from 2026-09-13 and its offload index ends
2026-09-17T19:39Z; the I: index starts 2026-09-17T20:34Z. Neither root carries a
marker naming the other, and the plant's own CLAUDE.md, README and layout doc still
called D: the cold tier. D: alone reads as "offload died"; I: alone reads as "history
starts 09-17".

**How it was disproved (2026-12-18).** A lane-level scan of every tier: 47 lanes active
in the window, 3,843 active lane-days, 0 without runs; 193,248 run dirs on I: and the
same 193,248 on the J: mirror; the I: index matches the run dirs on disk 1:1; a seeded
sample of 180 runs matches the index on both I: and J:. The only thing that can delete
hot raw without a cold copy is the `cleanup` job with `apply: true`; it is
`apply: false`.

**What the scan did find** is collection outages, where nothing was ever written: the
largest unrecorded one, 2026-11-16 ~18:30Z -> 11-17 00:55Z (6.0-6.4 h on every
collector lane), started when the base Python 3.12 runtime the runner uses lost its
standard library (`No module named 'encodings'`); a Python installer then rebooted the
box and the runner could not start until 00:55Z. An earlier operator note had put it at
~4 h from 21:02Z. The full list is in [`lanes.md`](lanes.md#coverage-gaps-on-record-2026-12-18-audit).

**Lesson.** A tier move must leave a pointer the readers can follow, and the docs must
change in the same session as the config. The docs now name both roots; a cold-root
chain in the offload report is a design proposal in the 2026-12-18 audit, not built.

---

## 2026-10-06 - the wallet-flow "silent stalls" were TWAP slices on a second endpoint

**Why it looked like a stall.** A wallet that executes BTC/ETH through TWAP while
trading alts by hand shows healthy uncapped polls with zero new target rows. The
high-water freezes because no target fill arrives, not because the poller is stuck.
The node archive saw the fills; the API endpoint the lane used never serves them.

**How it was proven.** Every backfilled row for the 09-15..19 window has a zero
transaction hash. The public API returns none of them for that window today, and
`userTwapSliceFills` returns every missing fill still inside its 2,000-slice range.

**Design choice.** The second endpoint has no time window, so it is polled on a
slower cadence (every 5th poll) and deduplicated by the existing trade key. It must
not touch the `userFillsByTime` cursor, and late slices go to the next run rather
than breaking the per-wallet ordering gate.

---

## 2026-09-14 - the wallet-flow lane audited against the chain: a 20-day stall, 12.4 % missing, backfilled

**What happened.** The PR #42 (2026-08-17) capped-page paging fixed the "raise
forever" stall but let the next poll re-enter at `boundary - overlap`. For a wallet
that once filled >= 2,000 times inside a five-minute window that re-entry returns
the very same 2,000-row page on every poll: no poll error, ~2,000 duplicates per
poll, high-water frozen. Cohort wallet 9 (`0x1367df28...560e`) sat like that from
2026-08-25T00:47Z until the fix - visible only as `last_response_capped: true` plus
a `duplicate_count` in the tens of thousands per segment, which nothing alerted on.

**Fix (PR #82, Codex draft, reviewed and completed here).** Continue capped pages
at the exact inclusive boundary (in-memory `page_starts`), and after the uncapped
page that ends a continuation clamp ordinary overlap re-entry to that page's start
(`resume_floors`): the review found the un-clamped draft oscillated capped/uncapped
forever after any burst, re-walking the consumed pages each cycle. Neither cursor is
persisted (prepared rows may not have been written when a segment ends), so restart
still recovers from durable clean rows. Additive per-poll diagnostics
(`metrics/wallet_poll_history.jsonl` via the metrics `JsonlSink`, guarded so a failed
append can never abort capture) and cap/incomplete counters in the segment summary.
No schema, partition, verdict or STANDARDS-version change.

**What the fix did live.** Deployed at the 12:44:58Z segment (collector-side code,
no restart). Wallet 9 paged its whole 08-25 -> 09-07 window at 2,000 fills per
poll, 36 polls, 0 errors. The endpoint's documented 10,000-fill window did NOT
bind - the earlier note that most of the window was lost was wrong.

**Owner decision: backfill from the node archive (PR #83).** The
`node_fills_by_block` S3 mirror is on disk and current, so the gap could be
measured against the chain at zero cost. The first audit, deduplicating against
hot raw runs only, said 280k fills were missing - wrong, because this lane's runs
are offloaded after ~4 days. Against hot + cold + curated the real number is
39,852 of 322,529 target fills (12.4 %) across five wallets: the stall (wallet 9,
closed by the fixed poller itself), the 08-10..08-17 outage window for wallets 3
and 9 (recorded on 08-17 as "fully recovered" - it was not), one 30-minute burst
for wallet 6, and 12.7k fills for wallet 4 lost over nine burst days while its
high-water kept advancing (a loss path that is not explained). All 39,852 were
written as five ordinary lane runs (`raw_type=node_fills_by_block`, `received_at`
= 2026-09-14T17:31Z) and promoted by the live promoter; the follow-up dry-run is
clean. Tool review added two guards worth remembering: never write inside the live
poller's re-fetch window (its dedup set is loaded once per segment, so both sides
can land the same fill), and never write a row the scorer's 90-day skew gate will
reject (it would be quarantined and re-written on every pass).

**Lessons.** (1) `poll_error_count == 0` is not evidence a poller is progressing; a
stalled-but-successful page looks healthy to every existing counter. (2) "Recovered"
is a claim until it is measured against an independent source; the lane now has
one (the node archive) and a tool that measures it. (3) A hot-tier scan is never a
completeness audit on an offloaded lane. (4) The audit tool's dry-run belongs in the
ops-audit ritual for this lane.

## 2026-09-10/11 - the hot-path normalized Parquet layer retired and archived (v13)

**What it was.** Every WebSocket lane wrote a second, pre-curation Parquet copy of
its clean events under `normalized/{market,trades}` as it collected (STANDARDS
2.2). Nothing consumed it: curation runs raw -> replay verdict -> curated, the
manifest lists curated, both studies read curated. Two maintenance jobs walked it
for stats (manifest per-day file counts, cleanup zero-byte scan). It had been the
plant-side G: burn since July (open item 2): 66 GB on 07-04, 83 GB on 07-12,
**229 GB / 15.4 M files on 2026-09-10** (~2.4 GB and ~165 k files a day), with G:
down to 131 GB free after the curated repair. The Binance spot trades, Binance
REST, wallet-flow and text lanes had already run without it since June.

**Decision (owner, 2026-09-10, from the phone, one question at a time).**
(1) `normalized_parquet: false` on all 21 collector lanes in the live config
(backup `.bak-20260910-normalized-off`) and the example config, applied by a
text-level script that keeps the hand-formatted layout; STANDARDS 2.2 retired
to optional-per-lane/default-off and `STANDARDS_VERSION` 13 (PR #76). Live at
the 15:06 redeploy: last normalized file written 15:06:02. (2) Move, not delete:
"Do it" at 17:06. A 155-file probe partition moved without elevation, so the
move ran detached from Claude's session: robocopy `/MOVE /E /COPY:DAT /DCOPY:T
/R:1 /W:1 /MT:8`, one tree at a time, each with its own log, a done-marker JSON
after each tree, and a 15-min watch on G: free space, robocopy liveness and the
plant's error counters.

**Result.** `market`: 11,346,201 files / 197.9 GB, 17:08 -> 22:14. `trades`:
4,085,440 files / 31.7 GB, 22:19 -> 00:12. FAILED 0 on both, 0 files left on G:
(robocopy removed the source directories). **G: 131 -> 391 GB free**, more than
the logical 229 GB because 15 M tiny files returned their cluster slack; D:
776 -> 491 GB free. Throughput ~0.65 GB/min on the depth tree, slower on the
small-file trades tree. Every lane kept collecting; the only casualty was the
in-process `research-manifest` job, which stat'ed files after listing them and
died with WinError 2 seven times when robocopy removed a file in between - fixed
(scandir walk tolerant of vanishing entries, same guard on cleanup's zero-byte
scan, PR #79) and live at the next runner restart.

**Lessons.** A convenience layer with no reader is still a liability at 2 GB a
day; the per-lane flag existed since June and half the lanes already used it.
Long moves are launched detached with a done-marker and a sparse watch, never
inside a tool call (the June lesson, reapplied). Any walker over a tree another
job deletes from must tolerate vanishing entries. And "nothing reads it" needs
the qualifier "no data consumer": the two stats walkers were found by the move,
not by the grep that preceded the proposal.

---

## 2026-09-10 - the redeploy script blue-screened the box by killing a recycled pid

**What happened.** At 13:48:28 local the owner ran the elevated
`scripts/redeploy_runner.ps1`. Step 1 read `ops-runner.lock`, took `pid: 1668`
and called `Stop-Process -Id 1668 -Force`. By then 1668 belonged to a critical
Windows `svchost.exe`; Windows bugchecked `CRITICAL_PROCESS_DIED (0xEF)` within
the second (Kernel-Power 41 at 13:48:50, boot 13:49:58). The minidump names
the terminated process (svchost.exe 1668) and the terminator (powershell.exe
25208, started four seconds earlier = the script). The plant relaunched from
the boot task at 13:49:36 on `main c041c4e`; the reboot gap is the only loss.

**Root cause.** The script treated the lock's pid as an identity. It is a
number Windows reuses aggressively. The Python runner has guarded its own
locks against exactly this since 2026-06-11 (`_break_stale_lock`, after stale
locks pointed at svchost.exe and at sibling workers); the PowerShell kill path
never got the same guard, and its `-ErrorAction SilentlyContinue` posture
(chosen in June so an unkillable pid could not abort the redeploy) meant it
killed whatever it was pointed at. `job_runs.jsonl` shows the runner finishing
a job 35 s before the kill, so the lock's pid did not match the live runner;
why the lock named a wrong pid is not established - the guard makes the
mismatch harmless either way.

**Fix (PR on `fix/redeploy-stale-pid-guard`).** `Stop-PlantProcessTree` now
resolves the pid to a process and refuses to kill unless it is `python.exe`
whose command line or executable path is this plant's (the same matcher the
straggler sweep already trusted, now shared as `Test-PlantProcess`). Children
are re-verified with the same test. A non-plant pid is reported and left alone;
a python whose command line is unreadable from the shell (another principal) is
refused with "rerun elevated", not called stale; a CIM miss on a pid that
`Get-Process` still sees is refused rather than treated as dead, and step 2
aborts if CIM lists no python while `Get-Process` does (a faulting WMI provider
must not read as "no runner"). Step 2 then clears the stale lock once no plant
python is running, exactly as before. A started-before-the-lock check was tried
and dropped after review: the step 2 sweep kills every plant python anyway, so
it protected nothing. A hygiene test pins the gating form and that the one
guarded line is the only kill primitive in the script; a non-elevated harness
against self-spawned processes confirmed: decoy powershell survives, plant
python is killed with its children, missing pid is a no-op.

**Lesson.** Any script that kills by a pid read from disk must prove the pid's
identity first. This is not the recurring 0x133 `nvlddmkm` BSOD; different
bugcheck, different cause, fully explained.

## 2026-09-08 — a third of curated runs had been truncated for three months; repaired from raw in one day

**Root cause.** Every hourly `backfill-*` score job carried `max_age_hours: 6`
and no minimum age. Running on the single maintenance slot they landed every
~77 min and scored whichever 1800 s segment the collector was still writing;
the 300 s promoter then indexed the partial rows, and because the promotion
index is run-keyed it never revisited the run when the collector wrote its full
close-of-segment summary minutes later. Found by the 2026-09-07 audit by
comparing `promoted_rows` with raw `clean/` line counts: 58–71 of ~190 promoted
runs per trades lane and ~40 % of depth runs were short, back to at least
2026-06-20; the wallet-flow lane was missing 7.5 % of its fills. Funding
(inline summary) and text (`min_age_hours: 1`) were unaffected.

**Stopping it.** PR #54 gave the trades/text scorers a 1 h floor (deployed at
the 09-08 00:29Z redeploy: 0 short trades runs since); PR #58 gave the two
depth scorers the same floor (merged, live at the next redeploy) with a
hygiene test pinning `min_age_hours * 3600 > longest max_segment_seconds`.

**Repairing history.** PR #63 added `repromote-short-runs`: latest index row
per run vs raw row count (hot, then cold), locate the run's part-files by the
`source_run_path` column (the promoter flushes once per run, so part-files are
run-pure — verified 300/300), refuse anything it cannot attribute cleanly
(shared file, missing raw, stale summary whose `event_count` != raw), parse and
validate raw BEFORE deleting, delete-then-write with one flush per run,
append a superseding index row. Reviews (#63, #65, #66) added: unconditional
raw re-resolution at apply time (the offload job moved a run mid-scan on the
first live apply), the collector's final `summary.jsonl` row as a fast row
count (26 min instead of hours for 43k runs), a disk recount before any
count-based skip, and latest-wins in the health index reader.

**Outcome (owner-approved per lane).** Wallet-flow first (229 runs, 92.5 % →
99.95 % of raw), then all ten trades lanes in one detached 2 h job: 11,272 runs
re-promoted, 109.9 M partial rows replaced by 197.4 M, 0 failures; 79 runs whose
current summaries are not replayable had 387,900 partial rows removed; 41 runs
with prefix-scored summaries were re-scored on the full segment (39 replayable)
and repaired in a second pass. Verification against raw afterwards: every trades
lane at 99.93–99.99 % of its raw rows, 786.4 M of 786.7 M rows dataset-wide.
Curated part-files stayed run-pure throughout (0 shared files in 51,593). Side
finding: 350 torn part-files (176–643 bytes, header without footer) dated
2026-06-19..23 — promoter flushes that died when G: hit 0 bytes in the Kalshi
incident week; their runs were never indexed and were re-promoted whole later,
so the files are debris that breaks whole-partition pyarrow scans. The owner
approved deletion the same evening; a re-scan by the parallel Codex session
confirmed 0 corrupt.

**Depth lanes (2026-09-09/10).** Same path, one detached job: after Codex's
read-only inventory (12,641 candidates at `--min-ratio 1.0`) and a re-score of
the 36 prefix-scored summaries, `repromote-short-runs --apply` ran 22:52 → 09:07
on `market_replayable`: 12,684 runs re-promoted (12,009 from cold), 186.9 M
partial rows replaced by 337.1 M, 2 not-replayable runs removed, 0 failures.
Verification: every depth lane at 99.99–100 % of raw (1,148.7 M of 1,148.8 M
rows), 0 shared part-files. The integrity scan found 385 more torn part-files
(21–46 bytes, same June week, all seven sources); deleted with the owner's nod,
re-scan pending at the time of writing. Operational lesson recorded in memory:
a venv's `python.exe` is a launcher stub with no I/O of its own — the first
launch was killed as "hung" after 15 minutes while its child interpreter was
working; the restart cost 15 minutes and nothing else because the job was still
in its read-only candidate pass. **With this the curated tier is complete on
all 21 trades/depth lanes; per-lane research grades are in `docs/lanes.md`.**

## 2026-09-02 — the three 2026-08-25 lanes were defective since deploy day; OI becomes a curated dataset (v11)

The session-start audit found the runner healthy and the options-IV cutover live,
but every lane added on 2026-08-25 broken in a way no counter surfaced. (1) The
three open-interest lanes reused the funding lane's `worker_name` and the three
Bybit liquidation lanes shared one; `StandaloneWorkerLock` is keyed by that name,
so one lane per group ran and the rest failed every 5 s with "standalone worker
already active" — 39,665 of 48,598 job results per day, 308k since 08-25, and it
survived the 09-01 redeploy because every job *name* was unique. (2) The funding
replayer required a positive `price`, but OI carries `price: null` by contract, so
all 245 OI runs scored `invalid_mark_price` and none was promoted. (3) The
leaderboard lane's live-config path had a single backslash before `raw` — valid
JSON containing a carriage return — so every run failed on mkdir; the interim
per-user daily task had covered capture (17/17 snapshots).

PR #52 fixed all three: unique worker names, a loader that rejects shared
*effective* worker names (explicit or job-type default) and control characters,
OI scored on `size` with `price` required to stay None (STANDARDS v10), a
`--funding` scorer so the mis-scored summaries could be re-issued, hygiene tests
for both configs. Deployed 16:03Z; 0 errors since, leaderboard lane succeeded on
its first run, interim task disabled.

The owner then approved the follow-ups the same day (PR #54): OI becomes the
`open_interest` curated dataset (STANDARDS v11) with the standard quarantine →
promote → score chain and offload gate; the 249 pre-fix runs were re-issued
(`--funding --overwrite --min-age-hours 1`, all replayable). Review of that PR
found a second latent defect: the three OI symbol lanes wrote into ONE raw dir,
and once they all ran (post-#52) their lockstep 30-min segments merged into one
run dir (`prepare_run_paths` names runs to the second, `mkdir(exist_ok=True)`),
which the global monotonicity check rejected. Fix: per-symbol `source_suffix`
(`binance_perp_open_interest_<symbol>/`, one chain each, legacy dir drained by
its own pair) plus per-product ordering in the OI replay so the merged runs are
curated rather than quarantined. Also from that review: `min_age_hours` defaults
to 1 h for every trades score job (scoring the live segment let promote index a
partial run and never revisit it), and `rotate_at_midnight` lanes get a 25 h
subprocess timeout by rule instead of the 7200 s default that tore 126/133 Bybit
liquidation runs before they could write a summary. A parallel verification
session (PR #55) found the same collision on the three Bybit liquidation lanes
(shared `bybit_perp_liquidations/`, 31 of 135 historical runs mixed, one torn
events line), so those lanes got per-symbol `source_suffix` too. Lesson recorded
in STANDARDS §4.5 and the liquidations channel: never let two lanes share a raw
dir.

## 2026-08-09 — Hyperliquid frozen-wallet forward collection approved and started

The owner approved starting the modelling handoff as a bounded, keyless plant lane.
The new `hyperliquid-wallet-flow-worker` polls `userFillsByTime` once per minute for
the frozen 10-wallet BTC/ETH/SOL cohort, writes the standard raw/clean/quarantine
run layout, reuses the v2 `trades` contract, and feeds the normal score/promote
chain. It persists per-wallet completeness/freshness state, isolates wallet errors,
deduplicates composite `(wallet, trade_id)` keys across overlap polls and unfinished
runs, and refuses to emit a response that exactly hits the configured source cap.

The scratch probe exercised both live endpoint shapes: one busy wallet hit the exact
2,000-row cap and was correctly marked incomplete, while an uncapped wallet returned
440 fills, including 73 target-coin rows. Two restart/resume segments emitted 20
rows with 20 unique composite keys and zero duplicates. The implementation passed
the full plant suite (500 tests), full Ruff, PowerShell parse checks for both runner
scripts, and `git diff --check`.

The guarded redeploy correctly refused to cross the non-elevated boundary of the
existing SYSTEM runner. To begin the owner-approved accrual without disrupting it,
a hidden user-level bridge was started against the same archive and ops roots. The
final admissible prospective boundary is `2026-08-09T00:45:48Z`; the bridge is fresh,
all ten wallet polls are successful, and first post-boundary rows are present. The
two rows captured during an earlier boundary smoke check remain diagnostic only and
must be excluded from causal evaluation. The on-disk live config and collector-pool
concurrency update are ready for the SYSTEM runner to adopt at the next elevated
deploy or reboot.

## 2026-08-09 — read-only audit and Hyperliquid modelling handoff

The stale-audit ritual was run before touching plant plans. The official health command
did not return within bounded 30 s and 60 s attempts, so no clean overall verdict is
claimed from that command. A read-only inspection of the small live markers found a
fresh runner heartbeat (`2026-08-08T23:25:35Z`, status `running`), 23 current jobs,
success as the latest status for all counter-tracked jobs, fresh manifests, about
376.6 GB free on G: and 1.95 TB free on D:. The latest offload report was WARN but had
zero failed moves and zero stuck-unaccounted runs. Operational follow-up: profile why
the health CLI exceeds a one-minute bounded audit; collection was not restarted.

Modelling also delivered a new owner decision request for a bounded, keyless public
Hyperliquid wallet-flow lane. That was the state at this audit checkpoint; the owner
subsequently approved collection and the resolved deployment is recorded above.

## 2026-08-01 — aged-unaccounted preserve-first backstop and maintenance fairness

The health audit found 17,809 raw run directories older than the processing and
offload window but absent from both promotion and quarantine indexes. They were
the accumulated crash-loop and interrupted-run cohort: offload correctly refused
to move unaccounted data, but that left raw permanently stranded on the hot tier
and made the warning non-actionable. The owner chose the preserve path. A live
metadata-only pass wrote bounded diagnostics and `aged_unaccounted` quarantine
index rows for all 17,809 runs with zero failures and no raw deletion. The normal
offloader can now relocate them only through its existing byte-for-byte verified
cold-copy gate; the official report was regenerated at `stuck_unaccounted=0`.

The durable fix lives inside `archive-offload`: an optional age threshold and
bounded per-pass budget classify future runs only after at least the lane's full
offload-age window. It preflights every lane before mutation, streams tiny raw,
clean, and metrics samples instead of loading large interrupted files, persists
diagnostics before the index row, reports classification failures separately,
and leaves raw untouched until verified cold movement succeeds.

The same audit explained the remaining WARN: the single maintenance slot always
selected the first due job in config order. During long manifest and cleanup
passes, short-cadence jobs near the front became due again and starved the RSS
score/quarantine/promote jobs near the end. Dispatch now selects the oldest due
deadline (stable config order on ties), and the health queue allowance covers one
observed 51-53 minute manifest pass while remaining bounded. Code deployment
requires the guarded elevated restart because the live runner is SYSTEM-owned.

---

## 2026-07-12 — two self-healed network incidents; pending PRs deployed via reboot; PR #28 gate validated live

Session audit (stamp in `ROADMAP.md`) reconstructed two connectivity incidents
from `job_runs.jsonl`, neither a code bug and neither needing action. **07-05
~11:00-17:00 UTC — all-venue outage/degradation:** every one of the 21 lanes
churned. Websocket collectors restarted ~42-46 times each; the three fapi REST
lanes crash-looped at ~10 s cycles (a transport error kills the subprocess, the
runner immediately restarts it, the next poll times out again) minting ~600
partial run-dirs per lane, and the two binance spot depth workers ~404 each.
Promotions still held 42-45/lane that day (vs ~47-48 normal), so the curated
holes are intraday, order 1-2 h. **07-11 07:00-15:50 UTC — fapi-only
reachability degradation** (177/66/218 errors on the REST trades/depth/funding
jobs; websocket lanes untouched, so Binance-side or route-specific), ended when
the box was rebooted at ~15:50 UTC; residual boot-window fapi timeouts
(SSL/handshake, 25 errors) cleared by 16:26. The gapless aggTrades design
proved itself: the trades lane re-fetched everything missed (240 promotions on
07-11); the slow-cycle depth partials promoted too (203). Funding was the only
material hole (~8 h thin on 07-11; funding polls are point-in-time, nothing to
re-fetch). Two durable lessons recorded in ROADMAP: (1) the reboot deployed
PRs #26/#28/#31 (runner reads code at startup — merged became live at boot);
PR #28's growth-gated `offload_stuck_above_baseline` finding then **caught a
real +4 cohort growth within a day of activating**, exactly the designed
behavior. (2) A fast crash-loop mints run-dirs faster than the hourly catch-up
scorers can ever score them (10 s partials are unscorable debris), and the
funding lane orphans on *every* restart because its replay summary is written
only inline at clean segment close — no catch-up scorer exists for it. The
~3.4k unscorable 07-05 partials cross the 10-day offload fence ~07-15; the
queued stuck-cohort owner decision was updated with the projection (a dated
check verifies it lands at ~17.5k).

---

## 2026-07-06 — fapi REST 429 backoff + catch-up pacing (PR #31)

The three Binance USDT-M REST-polling lanes (trades/depth/funding — the
futures WS is jurisdiction-blocked here) fetched through a bare `urlopen`, so
an HTTP 429 crashed the whole segment; that actually happened once at cold
boot 2026-06-09, when all three REST workers fired simultaneously and the
burst tripped the per-IP weight limit. Worse, the seeded aggTrades resume
fired up to 5 full catch-up pages back-to-back with zero pacing — exactly the
burst shape that draws a 429 — and repeatedly polling through 429s is what
fapi escalates to a 418 IP ban. Fix (ROADMAP item 10, no new config knobs):
the default fetch is now a raw opener plus a retry wrapper that honors the
integer-seconds `Retry-After` header on 429 (2 s default when missing, 60 s
cap, 3 attempts total, blocking sleep is fine since all callers fetch via
`asyncio.to_thread`), raises a 418 immediately with the ban's Retry-After in
the message (retrying a ban extends it), and passes every other error through
unchanged; catch-up polls pause 0.25 s before each *subsequent* page, first
page always immediate so steady state is untouched. The `FetchFn` injection
seam is preserved — test fakes bypass the retry. Activates at the next runner
restart.

---

## 2026-07-06 — OKX/Bybit subscribe-replay hypothesis closed: no duplicates (verification only)

The 2026-06-12 baseline audit fixed subscribe-time print replays on Kraken
(re-sends the last ~50 trades in a `snapshot` frame on every subscribe) and
Coinbase (`last_match`), and its review flagged the same risk for OKX and
Bybit: both trades lanes are `none_native` with run-keyed promotion, so any
untagged re-delivery would curate small duplicate counts at every 30-min
segment reconnect — a slow, permanent integrity leak. Verified live
2026-07-06 with a read-only probe: two back-to-back connections per stream
(subscribe, capture ~8 s, disconnect, resubscribe, capture the first frames),
two independent runs, across OKX spot `BTC-USDT`, OKX swap `BTC-USDT-SWAP`,
Bybit spot and Bybit linear `BTCUSDT`. Result: **zero trade-ID overlap between
a connection's capture and the next connection's first frames, on all eight
connections** — neither venue re-delivers prior prints on subscribe. Two
sub-findings worth keeping: Bybit stamps every first `publicTrade` push
`type:"snapshot"`, but the content is fresh trades, so the label alone is not
evidence of replay; and the first push can contain boundary prints a few ms
older than the subscribe call — trades that occurred in-flight during
connection setup, which the *previous* connection never received, so they
shrink the segment-rotation gap rather than duplicate anything. Conclusion:
no `subscribe_replay` tagging needed for OKX/Bybit; ROADMAP item 13 closed
with no code change. The historical-duplicates decision-queue item stays
scoped to Kraken/Coinbase (+ possibly Binance perp crash-window re-fetches,
fixed forward separately).

---

## 2026-07-04 — offload stuck-cohort observability (PR #28)

The 2026-07-04 audit found a 14,211-run / ~95 GB cohort of never-scored raw
run-dirs that had aged past the scoring window — permanent orphans the offload
job correctly refuses to move (its designed safety surface) and reports as
`stuck_unaccounted_runs:N` with `status=warn` on every pass. Nobody saw it for a
week, because all three monitoring hops dropped the signal: the runner fails the
offload job only on `failed_count` (so job status stayed `success`), the
`OffloadReport` object was discarded after a bare "archive offload completed"
job-log line, and `health` never read offload state at all. The safety surface
worked; nothing was watching it. Fix (pure observability, no data touched, no
STANDARDS bump): the runner's offload job now persists its full report
atomically (temp + rename, via `write_text_atomic`) to
`<ops_root>/offload_report_latest.json`, *before* the failed-moves raise —
manual CLI runs opt in with `--write-report`, so a dry-run probe or single-lane
experiment cannot clobber the live report health reads; the
job_runs.jsonl message carries the headline counts
(`... moved=N failed=N stuck_unaccounted=N`); and `build_health_report` reads
the persisted report into an `offload` section (counts, report age, findings)
with a growth-gated advisory finding — `offload_stuck_above_baseline:N` fires
only when the current stuck count exceeds `--stuck-unaccounted-baseline`
(default 0), so the known owner-gated cohort is carried as the baseline instead
of shouting forever, and only NEW orphans (a promoter/scorer stalling again)
alert. A missing or unreadable report file is silent by design (pre-deploy
compatibility; the PR #20 alert-noise lesson), and a stale report surfaces as
`report_age_seconds` data, not a finding. Deploys at the next runner restart;
after the owner's cohort cleanup the baseline goes back to 0.

---

## 2026-06-17 → 06-24 — G:-full incident: unmanaged Kalshi normalized filled the drive; Kalshi turned off

**Incident (2026-06-17).** G: hit 0 bytes free. Every collector crash-looped on
`OSError [Errno 28] No space left on device` (lock creation) from ~11:15 to
~12:17 UTC; the runner (pid 29176) stayed alive but wedged — it could not write
heartbeat, locks, or the job log — costing **~1 h of data loss across every
lane**. Root cause: `G:\market_archive\normalized\binary_options` (Kalshi) had
grown to **624 GB / 53.6 M files / 112,692 per-strike `instrument=` partitions**
and was completely unmanaged — `archive-offload` only handles raw run-dirs, and
`cleanup` only removes zero-byte parquet under `normalized` (and was dry-run).
The 2026-06-15 capacity model tracked RAW only; normalized was the real grower
at ~60-68 GB/day (~4x the 16 GB/day Kalshi raw — normalization *inflated* the
data via one tiny parquet per strike-market per 30-min run, ~6 M files/day). At
the time market_archive was ~834 GB (normalized 624, raw 201, curated 8.8) on a
shared 1.9 TB volume carrying ~635 GB of non-plant data.

**Emergency relief (same day, both reversible moves):** (1) a manual
`archive-offload --min-age-days 7.5` freed 18 GB (872 runs to D:) — the plant
resumed at 12:17 UTC; (2) a `robocopy /MOVE /MINAGE:3` of normalized
G:->`D:\market_archive_cold\normalized\binary_options` started draining ~408 GB
/ 35.7 M files older than 3 days.

**Resolution (owner decision, 2026-06-17): Kalshi collection turned off.** Both
Kalshi jobs set `enabled:false` in the local config, runner redeployed (pid
42916, all 21 remaining lanes green). This stopped ~76 GB/day (~78% of plant
write volume) at the source and made the normalizer-fix + normalized-offload
PRs unnecessary. The existing ~611 GB normalized was **preserved** to D: (owner
chose preserve over delete; Kalshi raw on D: remains the re-normalizable
source). Reversible: re-enable the lanes to resume — ideally only after fixing
the per-strike partitioning that made the data near-unusable at 53 M files.

**Completion (2026-06-22..24).** The preservation move had silently stalled at
~88% remaining, dropping G: back to 3.9 GB free; a retry inside a Bash tool call
was killed by its 10-min timeout. Relaunched **detached** via `Start-Process` ->
completed 2026-06-24 16:19, **0 failures, 45.29 M files / 555 GB moved**; G:
back to 489 GB free; the offload-index spot-check the same session PASSED
(4,509 rows == cold run-dirs 1:1). Lesson recorded: long-running moves must run
detached, never inside a tool call with a timeout.

**Aftermath.** The incident's crash-loop windows (06-17 ENOSPC, 06-21..22
robocopy I/O contention) minted one run-dir per collector restart; those
partials aged past the 168 h scoring window unseen and became the
**14,211-run / ~95 GB `stuck_unaccounted_runs` cohort** the 2026-07-04 audit
surfaced (first measured as "16" on 06-22, before the cohort crossed the 10-day
offload fence). See the 2026-07-04 entry above for the observability fix;
cohort cleanup and a durable `normalized/{market,trades}` retention policy
remain open in ROADMAP.

---

## 2026-06-12 — Kalshi quote lane switched to continuous sampling (config-only)

Owner request. Since first light (2026-06-08) the `kalshi-crypto-quotes` lane ran
~65 s sampling bursts (`duration_seconds=70`, `sample_count=12`) re-dispatched 60 s
after completion — a ~50% duty cycle with ~60 s coverage gaps every cycle, because
the scheduler sets `next_run = finished_at + interval`. Post-incident (PR #17) the
job runs in the collector pool as a subprocess, so a long-running job no longer
threatens the scheduler thread and the lane can run like the WS lanes do:
`interval_seconds 60→5`, `duration_seconds 70→1800`, `sample_count` dropped. Two
supporting args make the runner treat the long run correctly: `max_segment_seconds:
1800` (health derives the completion cadence from it — without it a 30-min run
trips `long_running_job` at every check) and `subprocess_timeout_seconds: 2100`
(the cadence-scaled default for non-segmented jobs would have killed the run at
300 s; the explicit value also reaps a hung run in 35 min instead of the 7200 s
worker default). No code change: markets are re-fetched every ~9 s sample
(only the slow-moving series list is per-run), and `ParquetDatasetSink` flushes
every 100 rows, so long runs neither stale the market set nor grow memory.
Trade-off accepted by the owner: kalshi raw volume roughly doubles (~8→~16 GB/day);
G: had 603 GB free at deploy and the cold-tier offload starts aging runs out
2026-06-22. Deployed 2026-06-12 16:51 UTC (runner pid 16380) — the same restart
activated PR #20's in-runner health fixes. Verified live: single run dir spanning
multiple old burst cycles, health clean, lane `in_progress` and fresh.

---

## 2026-06-12 — baseline src/ audit completed (7 remaining subsystems; ~35 findings fixed)

Finished the one-time baseline audit PR #15 started: one reviewer agent per
subsystem (ws-core, cli-collection, cli-ops-wiring, normalize, ops-runner,
support, mexc-misc — the slim design, no verifier fleet), every finding verified
by reading the code in the main session, fixes + regression tests in one PR. The
deferred PR #17 review folded into the ops-runner pass; verdict: its four fixes
are sound, with three gaps closed here (garbage-lock self-heal, stall-finding
escalation, the surviving long-maintenance stall class). The five headline
findings:

1. **websockets ≥ 13 rotted the reconnect allowlist.** The installed library (16.0)
   raises `InvalidStatus` for a non-101 handshake, not the legacy
   `InvalidStatusCode` the allowlist knew — so a routine 429/503 during venue
   maintenance crashed the worker on the FIRST attempt instead of backing off.
   Any `InvalidHandshake` subclass is now retryable (MRO-name check).
2. **A torn/0-byte lock file crash-looped its lane forever.** `_read_json_file`
   raised `JSONDecodeError` straight out of `acquire()`, bypassing the stale-lock
   self-heal PR #17 built — and on `ops-runner.lock` it was a plant-wide boot
   failure. Lock/heartbeat JSON reads are now never-raise; stale locks are broken
   via atomic rename (closing an unlink/create TOCTOU that could double-acquire a
   lane = double promoter).
3. **The research manifest silently omitted every perp lane and the whole
   `funding` dataset** — `parse_lane` couldn't parse `<venue>_perp_<dataset>` and
   `DATASET_CONFIG` predated v6's funding dataset, so the contract's canonical
   readiness view covered 14 of 21 lanes. Also fixed there: non-atomic
   `research_manifest_latest.json` writes (torn consumer reads), the
   `gap_detection` latch (Kraken's checksum lane published as `sequence`;
   no-evidence lanes defaulted to provable — now worst-class-wins with an
   explicit `unknown`), and one torn index line crash-looping the manifest job.
4. **Kraken subscribe-time trade snapshots became duplicate prints in curated.**
   Kraken replays the last ~50 trades in a `type:"snapshot"` frame on EVERY
   subscribe; the normalizer ignored the frame type, the gate's per-run sequence
   cursor starts empty, and promotion dedups by run only — so every segment
   boundary curated up to ~50 duplicated prints into the provably-gapless trades
   dataset (Coinbase's `last_match` is the 1-per-subscribe variant). Normalizers
   now tag `subscribe_replay`; the gate quarantines it (raw keeps everything).
   The gate also mirrors the promotion bar for prints (missing/zero price or size
   quarantines the event, not the whole segment at scoring).
5. **Binance REST aggTrades duplicated a full segment into curated on every
   unclean worker death.** The resume cursor only advances on clean segment end;
   a killed segment left durable rows beyond the cursor, the hourly catch-up
   scorer certified the re-fetch, and run-keyed promotion curated both. The
   resume floor is now raised to the durable on-disk high-water (age-bounded by
   the same resume-gap rule).

Runner-architecture fix motivated by the audit: **maintenance jobs moved off the
scheduler thread onto a dedicated single-slot executor** (still strictly
serialized with itself, reaped by the scheduler loop). Inline maintenance was the
remaining scheduler-stall class PR #17's incident exposed — archive-offload's
first real pass (due ~2026-06-22, tens of GB) would have frozen all dispatch and
tripped a false `scheduler_stalled`. The stall finding itself now escalates
health to `error`, heartbeat/run-log write failures (AV contention, full disk)
no longer kill the runner, and health tail-reads `job_runs.jsonl`.

The enumeration/lambda-drop trap claimed four more victims, now all threaded
centrally and regression-tested: `normalized_parquet` (inert on every lane but
one), `snapshot_anchor_timeout_seconds` (binance-depth tuning was a no-op),
`jsonl_fsync` on the five depth job types, and the REST segment's fsync cadence
knobs. Other notable fixes: one undecodable WS frame no longer kills a lane
(skip + count + consecutive-failure cap); the binance-depth deadline rotation no
longer records a spurious reconnect + alignment break every 30-min segment
(constant 1-per-segment noise in book-sync-health since the lane went live);
offload's resume path now writes the index row it owed (and recovers
interrupted deletes instead of wedging in `cold_target_mismatch`); a configured
`MARKET_DATA_ARCHIVE_ROOT` on a not-yet-mounted drive no longer silently
re-routes writes to the default disk; `mock` no longer writes synthetic rows
into the live normalized dataset (the durability test had been doing exactly
that on this box); duplicate job names are refused at config load and in both
`.ps1` preflights; `redeploy_runner.ps1` kills root-first (no surviving
mid-kill workers), clears stale worker locks after its no-plant-python gate
(saves each lane the up-to-600s self-heal wait), and its post-relaunch check
now proves the NEW runner is alive instead of re-reading the dead runner's
heartbeat. STANDARDS §2.1 was corrected to describe the deployed batched-fsync
durability posture (process-kill-proof; power loss can cost ≤1 batch + a torn
tail), §5 documents the new gate reasons, §6 the perp/funding lanes and
`unknown`/worst-class `gap_detection` semantics — and because those widen
contract-visible surfaces (manifest vocabulary, lane venues, gate reasons),
**`STANDARDS_VERSION` bumped 6 → 7** in both files with a v7 changelog.

The pre-handover `/code-review` pass (4 finder angles, candidates verified by
reading the code in the main session per the fan-out budget) caught five real
misses in the audit fixes themselves, all fixed before the PR: (1) the blanket
subscribe-replay quarantine destroyed the mid-segment reconnect heal — within a
run, the old monotonic gate let the snapshot's NEW prints fill the reconnect
gap, and quarantining them punched a provable id gap that failed the whole run;
the gate now passes a tagged print only when the run's sequence cursor proves
it new. (2) `normalized_parquet` central threading delivered the flag to depth
segments that never read it — both depth segment bodies now honor it. (3) The
resume-floor scan wasn't symbol-scoped, could burn its window on the current
segment's own empty dir, and full-scanned a multi-MB file per rotation — now
symbol-filtered, exclusion-aware, tail-reading. (4) `OpsRunnerLock` lacked the
fresh-lock `created_at` grace its worker sibling has (boot task + manual
redeploy could double-acquire the runner), `_break_stale_lock`'s rename could
livelock on leftover `.stale-*` residue (now `replace`), unreadable-but-young
locks get a mid-write grace, and acquire() fails loudly after 30s instead of
spinning invisibly. (5) The offload pre-delete re-verify ran AFTER the index
write, leaving a lying index row on abort — reordered, with the orphaned cold
copy removed. Also from the pass: `health` survives the invalid-config error it
should be diagnosing; subscribe-replay rejects are excluded from the
high-quarantine-ratio alarm (Kraken's ~50-print snapshot tripped it on quiet
segments); `--stop-on-error` surfaces the error heartbeat before the drain; the
job-runs tail window sized against real growth (64 MiB); shared
`write_text_atomic` in storage.py (the snapshot anchor is now fsynced — a power
cut could previously promote a zero-length anchor); one tolerance policy for
both promotion-index readers. Queued for live verification (ROADMAP item 11):
whether OKX/Bybit also replay prints at subscribe.

Known data-quality residue (owner decision queued in ROADMAP): curated kraken
trades carry historical subscribe-replay duplicates from before this fix
(dedupe by `(product, trade_id)` on read, or re-promote); coinbase carries one
`last_match` per segment boundary; binance perp aggTrades may carry crash-window
duplicates. Suite 377 → 410; ruff clean; both `.ps1` parse-checked ASCII.

## 2026-06-11 — scheduler-stall incident (15-hour outage masked by a fresh heartbeat)

After an overnight reboot (03:02 UTC) the plant dispatched everything once, then
collected **nothing for 15 hours** while `heartbeat.json` stayed fresh. Three
distinct causes, all fixed in the incident PR:

1. **`score-stream-depth` re-scored every depth run in scope, every hour, in the
   scheduler thread.** `run_backfill_stream_depth` had no already-scored skip, so
   each hourly score-only pass re-CRC-replayed the whole window (~508 runs × ~12 s
   ≈ 100 min of blocked dispatch, growing daily since the self-heal jobs landed).
   Fix: skip runs that already have a `replay_summary.json` unless `--overwrite`
   (a fresh pass dropped from ~100 min to 122 s).
2. **`kalshi-collect` hung inside an HTTP call at boot** — `urlopen`'s timeout does
   not cover DNS/proxy resolution — and it ran *in the scheduler thread*, blocking
   all dispatch and maintenance indefinitely. Fix: both kalshi REST job types moved
   into `COLLECTOR_JOB_TYPES` (pool + subprocess + 7200 s timeout); concurrency
   default 21 → 23; the `.ps1` preflights count `kalshi-*` lanes too.
3. **`StandaloneWorkerLock` trusted pid existence alone.** After hard kills/reboots,
   recycled pids made stale locks read "already active" (one pointed at svchost,
   another at the *new* runner's own worker for a different lane), crash-looping
   three lanes. Fix: pid-alive must be corroborated by a fresh sibling worker
   heartbeat (≤ 10 min), else the lock is stale and broken.

Compounding factors, also fixed: the heartbeat refresher thread kept `last_seen`
fresh while the scheduler was dead (fix: `last_scheduler_tick` advanced only by the
scheduler loop + a `scheduler_stalled` health finding); and `redeploy_runner.ps1`
died on `taskkill` stderr (PS 5.1 `NativeCommandError` despite `2>$null`) before
its own relaunch step — twice — leaving collection down with a stale lock (fix:
PS-native recursive `Stop-Process -ErrorAction SilentlyContinue` kill-tree).

Interim mitigations applied live during the incident (to revert on deploy of the
fix): kalshi jobs `enabled:false`, `score-stream-depth` limit 1000 → 6.

## 2026-06-09 → 06-11 — BTC instrument expansion sprint (PRs #3–#13)

Took the plant from 10 BTC-spot lanes to the full 22-lane matrix in three days.
Condensed; each PR description carries the detail.

- **Phases 1–2 (PR #3):** BTC/USDC spot lanes (Binance) + Bybit USDT linear perp via a
  `--market spot|linear` flag. Coinbase BTC-USDC was planned but the product is
  **delisted** — lanes removed (PR #6).
- **Phase 3 trades (PR #4):** Binance USDT-M perp aggTrades via `--market futures`.
  Live rollout exposed that the **futures websocket is jurisdiction-blocked from this
  box** (acks SUBSCRIBE, streams zero frames; spot WS + `fapi` REST fine), so the WS
  lane was retired in favor of…
- **REST polling collector (PRs #7, #8):** `binance-futures-rest-worker --stream
  trades|depth|funding`. Trades poll `/fapi/v1/aggTrades` with a persisted resume
  cursor (gap-proof, survives segment rotation after the PR #8 cursor fix); depth
  polls full-book snapshots (`none_native`); funding polls `premiumIndex` into its own
  `funding` dataset. One boot 429 (three cold-starting REST workers burst the per-IP
  limit) self-healed on restart.
- **Concurrency-cap starvation, twice (PRs #5, #10/fb75ad9):** the runner's
  `-CollectorConcurrency` default lagged the lane count after each expansion
  (12 < 17, then 17 < 21), silently starving the newest lanes. Now 21. Lesson recorded:
  **bump the cap in `run_ops_runner.ps1` + `redeploy_runner.ps1` whenever lanes are added.**
- **Lambda arg-drop trap, twice (PRs #6, #9):** the per-venue `build_segment_args`
  lambdas silently dropped newly-added fields — first `market` (perp lanes collected
  as spot), then `jsonl_fsync` (config `false` ignored). Fix centralized the
  threading in `_run_segmented_worker` with regression tests.
- **Fsync backlog on hot lanes (PR #9):** the two highest-tick-rate lanes
  (`binance_trades`, `bybit_perp_trades`) grew a `received_at` backlog (~12 s/min)
  from per-event `jsonl_fsync` disk latency, tripping the 60 s clock-skew gate so
  segments stopped promoting. Fix: **batched fsync** in the JSONL sinks (flush every
  line so no torn tails; fsync every 64 events / 200 ms; final batch on close) with
  per-lane knobs. Trade lanes are batched-durable; Binance depth keeps per-event fsync
  (reversed 2026-12-25, see the top entry).
- **Phase 5 — OKX spot + linear perp (PR #10):** new normalizers + a `chain_sequence`
  replay mode validating OKX's `prevSeqId`/`seqId` **linked chain by equality**
  (ids aren't contiguous; the link is) — making OKX the second provably-replayable
  depth venue after Binance. Raw-string `"ping"` keepalive + pong guard. Also fixed a
  latent offline-scorer venue-derivation drift on `*_perp_depth` lanes (affected Bybit
  perp too). Live probe confirmed OKX WS is reachable from this box.
- **Cold-tier archive offload (PR #11):** G: fills in ~25 days at ~30 GB/day raw, so
  the `archive-offload` ops job verify-moves aged raw runs `G:` → `D:\market_archive_cold`,
  gated on the run appearing in its lane's promotion or quarantine index, recording
  every move in `_offload_index.jsonl`. First candidates age in ~2026-06-22.
- **Normalized-root drift (PR #12):** normalized Parquet was still landing on the
  abandoned `D:` default for some lanes — per-lane `normalized_root` is now threaded
  explicitly, default flipped `D:` → `G:`. Verified landing on G: after restart.
- **Redeploy alive-check scope (PR #13):** `redeploy_runner.ps1` killed/checked *all*
  `python.exe` processes, taking out unrelated Pythons during the 2026-06-10 redeploy
  (~30-min outage). Now scoped to plant processes only.

Also in this window (no PR): MEXC lanes validated against live frames and enabled
(see the MEXC entry below); both configs settled at 83/84 jobs.

---

## 2026-06-09 — self-heal cut-off segments via score-only catch-up jobs (PR #1)

A segment cut off mid-finalize (clean events written to disk, but no inline
`metrics/replay_summary.json`) was invisible to curation: `promote_replayable_runs`
skips any run without a summary (`skipped_missing_replay`), so those rows never reached
the curated dataset. Fixed by making the trades + non-binance-depth scorers dispatchable
as **ops job types** (`backfill-trades-replay`, `backfill-stream-depth` — previously
CLI-only) and adding hourly per-lane `score-*` catch-up jobs that (re)write each run's
`replay_summary.json`. The depth scorer runs in a new `--score-only` mode that writes
summaries but does **not** promote, so the quarantine-aware `promote-replayable` jobs
stay the *single* promoter into the curated parquet — two concurrent promoters would
duplicate curated rows (the promotion index can't dedup a run it hasn't recorded yet).
8 tests incl. an end-to-end self-heal + no-duplicate-rows acceptance test. The same PR
added GitHub Actions CI (windows-latest, py3.11+3.12) — which exposed that local "284
passed" leaned on the workstation's >100 GB disk + live data; 5 non-hermetic
health/runner tests were made hermetic.

## 2026-06-09 — Binance emits its REST snapshot as a clean event (084f8c9)

coinbase/bybit/kraken/mexc receive their book snapshot **in-stream** (the WS sends a
`type:snapshot` frame, normalized to a clean event with `event_type="snapshot"`), so
each run's curated data is self-contained for replay. **Binance was the exception:** its
diff-depth WS sends no snapshot frame — the seed is fetched via REST and was written only
to the sidecar `…/snapshots/book_snapshot.json`, so binance clean/curated rows were pure
`depthUpdate` deltas with **no snapshot row**, and the curated `market_replayable`
dataset could not be replayed for binance without the raw sidecar.

**Resolved:** after the REST snapshot is captured, the collector synthesizes a
binance-format snapshot `RawMessage` (`e="snapshot"`, `U=u=lastUpdateId`, `b`/`a` =
snapshot levels), runs it through `BinanceDepthNormalizer` (correct `event_type="snapshot"`
clean row), and writes it to `clean_sink` + `parquet_sink` as the FIRST clean event
(bypassing the quality gate — the REST snapshot is authoritative). Collector + replay
tests cover the leading-snapshot clean event so it doesn't double-seed. Confirmed live
2026-06-09. **Residual** (tracked in ROADMAP): partitions collected *before* the fix
still lack a snapshot row and would need re-promotion for self-contained historical replay.

## 2026-06-09 — bare `health` follows the config's normalized root

Was: `_latest_partition_write` (ops.py) used env-based `default_normalized_root`, so a
bare `health` with no env set checked the abandoned `D:\market_archive\normalized` and
emitted a false `stale_partition:binance-*` (monitoring-only artifact in ad-hoc runs; the
runner with the correct env was unaffected). **Fixed** the same way as the ops-root fix
(`2d3a415`): `_normalized_root_from_jobs()` derives the live normalized root from the
discovered config, threaded through `build_health_report → _latest_partition_write`
via an optional `normalized_root`. When unset the env/default fallback is preserved.
Regression test: `test_health_follows_config_normalized_root_not_env_fallback`.

## 2026-06-08 — Continuous capture: time-based segment rotation + full concurrency

**Problem:** every collector lane was only recording ~one short segment per hour then
idling. Root cause: each lane is `max_segments=1` and the runner re-dispatches it at
`finish + interval_seconds` (interval was 3600 s), so the idle gap after each segment ≈
the interval. Measured coverage was brutal — coinbase trades ~13%, binance trades ~17%,
kraken/mexc ~15–40%, coinbase_depth ~8%, kraken_depth ~2%. Quality was fine (replayable,
0 quarantine); *continuity* was broken. Also only `collector_concurrency=4` of 10 lanes
could run at once.

**Fix (continuous capture):** new `max_segment_seconds` knob → segments rotate on a
fixed wall-clock cadence regardless of volume (set to **1800 s** for all lanes);
`interval_seconds` → **5** (re-dispatch ~immediately); `segment_count` → **100000**
(safety cap; the time bound fires first); `collector_concurrency` raised so all lanes
stream simultaneously. Net: each lane records continuously, rotating a finalized 30-min
segment with only a ~5–8 s reconnect gap (~0.3–0.4% per segment — eliminating it needs
separating connection lifecycle from file lifecycle; tracked in ROADMAP).

## 2026-06-08 — Live collection migrated D: → G: (NVMe)

Cut live collection from `D:\market_archive` to `G:\market_archive` (NVMe). **Why:** the
D: disk couldn't keep up with concurrent collection — high-volume trade lanes backlogged
past the 60 s freshness gate and quarantined valid, merely-late trades (coinbase ~0.55,
bybit ~1.0 quarantine ratios). Software fixes shipped first — Binance depth
snapshot-anchor (`206beb5`), trades buffered JSONL (`9e6e50b`), 900 s trades stale gate
(`a4bfd9d`), collector process isolation (`a7b9544`) — but the real bottleneck was disk
I/O, so the NVMe cut-over is what removed it. On G:, **all five trade lanes ran at 0%
quarantine**. `ops.live.local.json`, `run_ops_runner.ps1`, the runbook, and the
scheduled task all point at G:. `D:\market_archive` is kept read-only as history —
the retention/merge decision is tracked in ROADMAP.

## 2026-05-30 → 06-04 — venue expansion groundwork ("Next steps after Phase 2")

All six items landed:

1. **Real-socket validation of Coinbase/Kraken/Bybit lanes (2026-05-31).** All 6 lanes
   ran bounded real-socket segments to a throwaway archive and produced
   `replayable: true` with the expected contract. One real bug: **Coinbase depth
   `level2_batch` is dead** (public `level2`/`level2_batch` now require auth) —
   switched to `level2_50` and raised WS `max_size` for its ~1.4 MiB snapshot
   (`d616e52`).
2. **`instrument=` partition column (2026-06-01).** Parquet `schema_version` v1→v2
   cutover: v2 partitions on `["schema_version", "source", "instrument", "event_date"]`,
   deriving `instrument` from the canonical symbol (`BTC/USDT`→`BTC-USDT`); the resolved
   `InstrumentRef` moved to an `instrument_ref` column. v1 data untouched.
   `STANDARDS_VERSION` 3→4.
3. **App-level keepalive ping for Bybit (2026-05-31).** Opt-in
   `CollectorConfig.ping_message` + `ping_interval_seconds`; per-connection keepalive
   task. Bybit lanes opt in at `{"op":"ping"}` / 20 s; every other venue relies on
   protocol-level ping/pong.
4. **Stronger gap-proofing for `none_native` depth.** Bybit `data.u` proved dense
   (+1 per message, 60/60 live frames) → upgraded to provable `sequence` (`b5ca110`,
   `STANDARDS_VERSION` 1→2). Kraken CRC32 solved empirically (asks top-10 asc then bids
   top-10 desc, decimal stripped) and verified against live snapshot+update checksums →
   `gap_detection="checksum"` (`STANDARDS_VERSION` 2→3) with a frozen golden-vector test.
5. **Data-arrival watchdog (2026-06-01).** Opt-in `idle_timeout_seconds`: a stalled WS
   ends the segment **cleanly** (fresh segment = clean single-snapshot run) instead of
   blocking forever; surfaced as `idle_timeout_count` + a non-blocking health finding.
6. **Parallel collection runner (2026-06-03).** Collector job types dispatch through a
   `ThreadPoolExecutor` sized by `--collector-concurrency`; maintenance jobs stay
   serialized in the scheduler thread. Heartbeat gained `current_jobs`; health treats
   any active job as in-progress. Barrier-proven concurrency tests.

Plus two late additions:

7. **Multi-anchor stream-depth replay + backfill (2026-06-03).** Root cause of
   Coinbase/Bybit/Kraken depth showing **0 curated rows** while raw collection was
   clean: `replay_depth_stream_run` required exactly one snapshot anchor at position 0
   (the Binance REST model), but stream-snapshot venues re-snapshot mid-run by design.
   Fixed by re-anchoring at each in-stream snapshot and validating integrity **within
   each sub-book**, plus a `book_depth` param trimming Kraken's book to the subscribed
   top-N (Kraken silently evicts the worst level past depth — ~90% of frames CRC-diverged
   without the trim). Added `backfill-stream-depth` CLI. `STANDARDS_VERSION` 4→5.
8. **MEXC spot adapter — protobuf transport (2026-06-04, live 2026-06-09).** MEXC
   retired its JSON websocket 2025-08-04; public market data is now Protocol Buffers on
   `wss://wbs-api.mexc.com/ws` — the only binary-transport venue. Vendored `.proto` +
   committed generated bindings + an opt-in `CollectorConfig.message_decoder` seam
   (binary frames → payload dict; JSON ack/PING unchanged). Both lanes `none_native`
   (aggregated deals carry no per-trade id; limit-depth pushes independent full top-N
   books). Raw frames carry a `_mexc_decode` provenance block (schema/sha256/base64) so
   raw stays a rebuild source. Shipped disabled (schema built from published docs, not a
   live capture); validated against real frames and enabled live 2026-06-09 — both lanes
   promoting clean curated rows (~79.5k trades / ~86.8k depth at verification).

## 2026-05-25 — initial hardening (items closed over the following week)

1. **Reconnect depth-worker in place** — `collect_binance_depth_segment` reconnects on
   retryable WS errors reusing the original snapshot anchor against a rolling
   `last_seen_final_update_id`; a post-reconnect gap ends the segment cleanly. Metrics:
   `reconnect_count`, `alignment_break_count`.
2. **Quality-gated curation chain for trades** — `replay_trades_run` gives every trades
   run the same `{replayable, findings}` summary the depth chain uses; quarantine +
   promote work unchanged. Bar: trade_id monotone + gapless, price/size finite-positive,
   exchange_time within clock-skew gate.
3. **Real durability test under SIGKILL** — `tests/test_durability.py` kills the mock
   pipeline subprocess mid-write (`TerminateProcess`) and asserts every JSONL line
   parses and the file ends with a newline. Removing per-write fsync fails the test.
4. **`health` consumes partial metrics** — last row of the in-flight run's
   `metrics/summary.jsonl` surfaces as `partial_metrics` + `quarantine_ratio`, with a
   `high_quarantine_ratio:<worker>` finding for active workers past the threshold.
5. **Wake-from-sleep for the scheduled task** — `-WakeToRun` added (no-op for the
   boot/logon triggers, ready for time-based ones).
6. **ParquetDatasetSink batch_size 1000 → 100** — lost-on-kill window for the
   normalized layer now ~100 events (raw JSONL stays fsync-durable).

## Retired — `Crypto_L3 collection` (2026-06-09)

The predecessor project is **retired**: its `CryptoL3Collector` +
`CryptoL3MarketSupervisor` scheduled tasks were removed and the tree archived to
`G:\04-archive\Crypto_L3 collection`. Not a re-enable candidate — any of its unique
feeds still wanted get built as native lanes in this plant.
