# Active lanes and research-grade status (snapshot 2026-09-19; drift corrected 2026-12-18)

Owner directive 2026-09-09 was **stabilize this set; no new lanes**; the owner
SUPERSEDED it on 2026-09-17 ("there is nothing to stabilize if nothing is
complete") and approved the ETH/SOL completeness build in lanes 34-43 below.
47 enabled lanes from `ops.live.local.json` since the 2026-10-06 redeploy added the three
Hyperliquid WS trades lanes 45-47 (44 before). The live config holds 50 jobs of a
collector type (`COLLECTOR_JOB_TYPES`, re-counted 2026-12-19): the 47 enabled lanes plus
three disabled ones, `binance-perp-liquidations` (fstream delivers no frames from this
host) and `kalshi-crypto-quotes` / `kalshi-crypto-discovery` (off since the 2026-06-17
disk incident). Lanes 48-56 below exist only in
`ops.live.example.json` (shipped `enabled:false`); they are not in the live config.
Permanent coverage gaps and data caveats found since this snapshot are listed in
[Coverage gaps on record](#coverage-gaps-on-record-2026-12-18-audit). "Grade" is what a research consumer can
assume if the plant is left exactly as it is. The curated tier was repaired
end to end on 2026-09-08 (trades) and 2026-09-10 (depth), so the full history
counts. Caveats that apply to every lane are listed after the tables.

## By category — what a reader can rely on, and for how long

"Stable since" = the date from which the lane has run in its current form with
curated data complete against raw. History lengths are as of 2026-09-10.

| Category | Lanes | Research grade | Stable since | History | Caveats |
| --- | --- | --- | --- | --- | --- |
| BTC spot trades | 7 books, 6 venues | **A** Binance, Coinbase, Kraken (gap-proof ids); **B** Bybit, MEXC, OKX | 2026-06-08 | 94 d | dedupe at read; 9–21 s per 30-min segment (measured 2026-12-18); holes: see the caveats and the coverage-gap section |
| BTC spot depth | 7 books | **A** Binance, Coinbase, Kraken, Bybit, OKX; **B** MEXC | 2026-06-08 | 94 d | Binance pre-06-09 partitions lack the synthesized snapshot row |
| BTC perp trades | Bybit, OKX (WS); Binance (REST 1 s) | **A** Binance (gap-proof, ~1 s late); **B** Bybit, OKX | 2026-06-09 | 93 d | Binance latency from polling |
| BTC perp depth | Bybit, OKX (WS); Binance (REST 2 s) | **A** Bybit, OKX; **B** Binance (2 s snapshots) | 2026-06-09 | 93 d | |
| Funding / mark / index | Binance BTC | **A** | 2026-06-09 | 93 d | one orphan run per restart, accounted |
| Open interest | Binance BTC, ETH, SOL | **A** forward since 2026-11-12 (v20 receipt-order scoring) | 2026-09-08 (v11 per-symbol); curated complete again from event_date 2026-11-12 | 08-25..09-08 quarantined; curated missing 41/44/46 event dates (BTC/ETH/SOL) between 09-03 and 11-11 (`non_monotonic_event_time` quarantine era; raw intact on the cold tier, repair is an owner decision) | daily 5-min history 2020→ outside the plant (`G:\03-reference-data\binance_futures_metrics`) |
| Liquidations | Bybit BTC/ETH/SOL; OKX all swaps | **B** Bybit (clean, not gap-proof); **B** OKX (v12 receipt-ordered verdict, deployed + history re-scored 2026-09-10) | Bybit 2026-09-08; OKX 2026-09-06 (hot history) | 2 d / 4 d hot + cold since 08-25 | raw only; OKX: use `received_at` and per-product order (venue-delayed batches); details later than 1 h are quarantined by the live gate (15 min before 2026-09-10 15:06). **Measured 2026-12-18:** 39.3 % of OKX detail rows over 14 d are in `quarantine/events.jsonl` (BTC-USDT-SWAP 54.0 %), 7-day ratio 0.234 above the plant's 0.20 threshold; a reader of clean events alone sees under half of the BTC details |
| Options snapshots | Binance BTC/ETH chain 15 min; Deribit BTC/ETH 5 min | **R** reference | 2026-09-01 in the plant | 9 d here + V1 series since 2026-05 in `G:\Binance_IV_V1` | missed snapshots permanent; V1 Deribit gap 08-11..27 |
| Hyperliquid wallet flow | 10 frozen wallets, BTC/ETH/SOL | **A** (prospective) | 2026-08-09 | 32 d | 60 s poll; frozen cohort. **Audited against the chain 2026-09-14:** 39,852 of 322,529 target fills (12.4 %) were missing (wallet-9 stall fixed in PR #82; wallets 1/3/4/6 lost fills by another path) and were backfilled from `node_fills_by_block` with `raw_type=node_fills_by_block`, `received_at` 2026-09-14T17:31Z - receipt-time evaluations must exclude those rows (STANDARDS 4.7). Completeness is now measurable: `backfill-wallet-flow-from-node` dry-run. **2026-10-06:** the "other path" was TWAP slice fills, absent from `userFillsByTime`; the poller now also reads `userTwapSliceFills` (`raw_type=userTwapSliceFills`). TWAP-executed target fills before that deploy are missing, and after 2026-09-26 no node archive exists to backfill them. **2026-12-18:** curated wallet-flow (`instrument=BTC|ETH|SOL`) is 49.7 % duplicate rows (1,785,525 rows, 899,004 distinct trade_ids) because the lane re-emits old fills after offload; dedupe on `trade_id` is mandatory until the fix and the owner-gated repair |
| Hyperliquid leaderboard | daily | **R** | 2026-08-17 | 24 d | point-in-time reference |
| Hyperliquid public trade tape + wallets | BTC, ETH, SOL perps (WS) | **B** (`none_native`) | 2026-10-06 (redeploy) | forward-only | every clean print carries `users` = [buyer, seller]; replaces the S3 fill archive that stopped 2026-09-26; curated `instrument=BTCUSDC` etc., never add to the wallet-flow `instrument=BTC` partition |
| Hyperliquid universe positions | hourly ingest of the ladder study's sweeps | **R** reference | 2026-09-15 (sweep series; lane live at the next redeploy after 2026-09-19) | 97 sweeps on 09-19 | the study's derived rows, not venue bytes; coverage 83-95 % of OI; series ends with the study (2027-03-31) unless extended |
| Text | RSS, 5 feeds | **A** for what it is | 2026-07-16 | 56 d, ~74 items/day | thin; `ingestion_ts` is the clock |

Pre-2026-06-08 coverage exists only as the read-only `D:\market_archive`, not
merged (ROADMAP open item 1).

## OI polling cadence correction (2026-09-22)

The live BTC/ETH/SOL OI jobs specify `poll_interval_seconds: 1`; the previous
60-second entries below were stale. At 10:39 UTC on September 22, the last 31
raw receipt timestamps sampled per symbol had median spacings of 1.314 s (BTC),
1.323 s (ETH) and 1.313 s (SOL), with sampled maxima of 4.314 s, 3.945 s and
3.558 s respectively. The configured interval is not an exact delivery cadence
or a guarantee that the venue's OI value updates every second. This bounded
check does not establish when the setting changed, historical one-second
coverage, or whole-day completeness. Other inventory dates above are unchanged.

## Per lane

| # | Lane | Venue | Instrument | Data | Capture | Curated target | Grade |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | binance-btc-trades | Binance spot | BTCUSDT | trades | WS, 30-min segments | trades_replayable | **A** gap-proof (dense trade ids) |
| 2 | binance-btc-depth | Binance spot | BTCUSDT | depth | WS | market_replayable | **A** sequence-proven book; pre-2026-06-09 partitions lack the synthesized snapshot row |
| 3 | binance-btcusdc-trades | Binance spot | BTCUSDC | trades | WS | trades_replayable | **A** |
| 4 | binance-btcusdc-depth | Binance spot | BTCUSDC | depth | WS | market_replayable | **A** |
| 5 | coinbase-btc-trades | Coinbase | BTC-USD | trades | WS | trades_replayable | **A** gap-proof; one `last_match` duplicate per segment boundary before the fix |
| 6 | coinbase-btc-depth | Coinbase | BTC-USD | depth | WS | market_replayable | **A** multi-anchor snapshot replay |
| 7 | kraken-btc-trades | Kraken | BTC/USD | trades | WS | trades_replayable | **A** gap-proof; up to ~50 subscribe-replay duplicates per boundary, dedupe by trade_id |
| 8 | kraken-btc-depth | Kraken | BTC/USD | depth | WS | market_replayable | **A** checksum-verified book (BTC/USD precision table only) |
| 9 | bybit-btc-trades | Bybit spot | BTCUSDT | trades | WS | trades_replayable | **B** `none_native`: structurally clean, not gap-proof (UUID ids) |
| 10 | bybit-btc-depth | Bybit spot | BTCUSDT | depth | WS | market_replayable | **A** `u` sequence chained |
| 11 | mexc-btc-trades | MEXC | BTCUSDT | trades | WS | trades_replayable | **B** `none_native`, no trade id at all |
| 12 | mexc-btc-depth | MEXC | BTCUSDT | depth | WS | market_replayable | **B** `none_native` (version captured, not yet proven dense) |
| 13 | okx-btc-trades | OKX spot | BTC-USDT | trades | WS | trades_replayable | **B** `none_native` |
| 14 | okx-btc-depth | OKX spot | BTC-USDT | depth | WS | market_replayable | **A** sequence + checksum |
| 15 | bybit-perp-trades | Bybit linear perp | BTCUSDT | trades | WS | trades_replayable | **B** `none_native`; lowest-latency perp print feed |
| 16 | bybit-perp-depth | Bybit linear perp | BTCUSDT | depth | WS | market_replayable | **A** |
| 17 | okx-perp-trades | OKX swap | BTC-USDT-SWAP | trades | WS | trades_replayable | **B** `none_native` |
| 18 | okx-perp-depth | OKX swap | BTC-USDT-SWAP | depth | WS | market_replayable | **A** |
| 19 | binance-futures-rest-trades | Binance USDT-M perp | BTCUSDT | aggTrades | REST 1 s poll | trades_replayable | **A** gap-proof ids, but `received_at` lags the venue by the poll (0.5–1.5 s) |
| 20 | binance-futures-rest-depth | Binance USDT-M perp | BTCUSDT | depth | REST 2 s poll | market_replayable | **B** 2-second snapshots, not a stream |
| 21 | binance-futures-rest-funding | Binance USDT-M perp | BTCUSDT | funding, mark, index | REST 5 s poll | funding | **A** inline summary, one orphan run per worker restart (accounted) |
| 22 | binance-btc-open-interest | Binance USDT-M perp | BTCUSDT | open interest | REST 1 s configured poll | open_interest | **A since 2026-09-08** (v11 per-symbol dirs), forward-clean since the v20 deploy 2026-11-12; curated holes 09-03..11-11 (see coverage gaps); 2026-08-25..09-08 legacy dir quarantined; daily 5-min history 2020→ lives outside the plant (Vision zips) |
| 23 | binance-eth-open-interest | Binance USDT-M perp | ETHUSDT | open interest | REST 1 s configured poll | open_interest | **A since 2026-09-08**, as lane 22 |
| 24 | binance-sol-open-interest | Binance USDT-M perp | SOLUSDT | open interest | REST 1 s configured poll | open_interest | **A since 2026-09-08**, as lane 22 |
| 25 | bybit-btc-liquidations | Bybit linear perp | BTCUSDT | liquidations | WS, day segments | raw only | **B** structurally clean day runs since 2026-09-08; `none_native`; 2026-08-25..09-08 shared-dir runs mixed-symbol |
| 26 | bybit-eth-liquidations | Bybit linear perp | ETHUSDT | liquidations | WS, day segments | raw only | **B** as above |
| 27 | bybit-sol-liquidations | Bybit linear perp | SOLUSDT | liquidations | WS, day segments | raw only | **B** as above |
| 28 | okx-swap-liquidations | OKX | all swaps | liquidations | WS, day segments | raw only | **B** `none_native`, structurally clean under the v12 receipt-ordered verdict (STANDARDS 4.10, deployed 2026-09-10; 23 finished hot runs re-scored, all replayable, venue lag and per-product reorders on record as informational findings). Use `received_at` and per-product order; the live gate quarantines details later than 1 h since 2026-09-10 15:06 (15 min before; v13); pre-09-06 runs are on the cold tier with pre-v12 summaries. 2026-12-18: 39.3 % of detail rows (14 d) quarantined as late; read `quarantine/events.jsonl` too |
| 29 | binance-options-chain-snapshot | Binance eapi | BTC, ETH chains | options chain | REST every 15 min | raw only | **R** reference snapshots, not a book; occasional missed snapshots are permanent |
| 30 | deribit-options-snapshot | Deribit | BTC, ETH | option + future summaries | REST every 5 min | raw only | **R** reference snapshots; 17.8-min gap 2026-09-08; `open_interest` is 8 h old since 2026-11-10 (per-lane caveats) |
| 31 | hyperliquid-wallet-flow | Hyperliquid | 10 frozen wallets, BTC/ETH/SOL | fills | REST 60 s poll | trades_replayable | **A** per-wallet ordering (v9), availability = receipt; frozen cohort, prospective from 2026-08-09; curated 49.7 % duplicate rows as of 2026-12-18 (re-emission after offload): dedupe on `trade_id` |
| 32 | hyperliquid-leaderboard-snapshot | Hyperliquid | all wallets | leaderboard | REST daily | raw only | **R** daily point-in-time reference since 2026-08-17 |
| 33 | text-rss | 5 news feeds | — | articles + edits | HTTP 120 s poll | text | **A** for what it is: ~74 items/day, `ingestion_ts` is the clock, edits kept |
| 34 | binance-eth-funding | Binance USDT-M perp | ETHUSDT | funding, mark, index | REST 5 s poll | funding | **A** live 2026-09-17 20:48Z |
| 35 | binance-sol-funding | Binance USDT-M perp | SOLUSDT | funding, mark, index | REST 5 s poll | funding | **A** live 2026-09-17 20:48Z |
| 36 | bybit-eth-perp-trades | Bybit linear perp | ETHUSDT | trades | WS | trades_replayable | **B** `none_native` |
| 37 | bybit-sol-perp-trades | Bybit linear perp | SOLUSDT | trades | WS | trades_replayable | **B** `none_native` |
| 38 | bybit-eth-perp-depth | Bybit linear perp | ETHUSDT | depth | WS | market_replayable | **A** `u` sequence chained |
| 39 | bybit-sol-perp-depth | Bybit linear perp | SOLUSDT | depth | WS | market_replayable | **A** `u` sequence chained |
| 40 | okx-eth-perp-trades | OKX swap | ETH-USDT-SWAP | trades | WS | trades_replayable | **B** `none_native` |
| 41 | okx-sol-perp-trades | OKX swap | SOL-USDT-SWAP | trades | WS | trades_replayable | **B** `none_native` |
| 42 | okx-eth-perp-depth | OKX swap | ETH-USDT-SWAP | depth | WS | market_replayable | **A** sequence + checksum |
| 43 | okx-sol-perp-depth | OKX swap | SOL-USDT-SWAP | depth | WS | market_replayable | **A** sequence + checksum |
| 44 | hyperliquid-universe-positions-snapshot | Hyperliquid (via hl-liquidation-ladder sweep) | ~22k wallets, BTC/ETH/SOL positions | positioning (szi, entry, liq px, leverage, margin, account value) | hourly INGEST of the sweep Parquet, sha256-verified vs its manifest | raw only | **R** reference (STANDARDS 4.11); tier 5, owner 2026-09-19; configured, live at the next redeploy |
| 45 | hyperliquid-btc-trades | Hyperliquid | BTC perp (BTCUSDC) | trades + buyer/seller wallets | WS `trades`, 30-min segments | trades_replayable (`instrument=BTCUSDC`) | **B** `none_native` (tid unique, not dense). Owner-approved 2026-10-06, live from the 2026-10-06 redeploy; **forward-only** (the public WS has no history; S3 fill archive ended 2026-09-26). `metadata.users` = `[buyer, seller]` as the venue lists them, independent of `side` (taker = buyer if side B, seller if A); prints without a valid pair are quarantined, so every clean row is wallet-attributed. Subscribe-snapshot prints (~30 per connect) are quarantined as `subscribe_replay`; dedupe on `tid` to recover reconnect-gap prints from quarantine (STANDARDS 4.15) |
| 46 | hyperliquid-eth-trades | Hyperliquid | ETH perp (ETHUSDC) | trades + buyer/seller wallets | WS `trades` | trades_replayable (`instrument=ETHUSDC`) | **B** as lane 45 |
| 47 | hyperliquid-sol-trades | Hyperliquid | SOL perp (SOLUSDC) | trades + buyer/seller wallets | WS `trades` | trades_replayable (`instrument=SOLUSDC`) | **B** as lane 45 |
| 48 | bybit-xlm-perp-trades | Bybit linear perp | XLMUSDT | trades | WS | trades_replayable | **configured, disabled** (alt panel 2026-10-13; grade inherits lane 36 once activated and verified) |
| 49 | bybit-xlm-perp-depth | Bybit linear perp | XLMUSDT | depth | WS | market_replayable | **configured, disabled** (alt panel; grade inherits lane 38 once activated and verified) |
| 50 | bybit-gram-perp-trades | Bybit linear perp | GRAMUSDT | trades | WS | trades_replayable | **configured, disabled** (alt panel 2026-10-13; grade inherits lane 36 once activated and verified) |
| 51 | bybit-gram-perp-depth | Bybit linear perp | GRAMUSDT | depth | WS | market_replayable | **configured, disabled** (alt panel; grade inherits lane 38 once activated and verified) |
| 52 | bybit-trx-perp-trades | Bybit linear perp | TRXUSDT | trades | WS | trades_replayable | **configured, disabled** (alt panel 2026-10-13; grade inherits lane 36 once activated and verified) |
| 53 | bybit-trx-perp-depth | Bybit linear perp | TRXUSDT | depth | WS | market_replayable | **configured, disabled** (alt panel; grade inherits lane 38 once activated and verified) |
| 54 | bybit-mega-perp-trades | Bybit linear perp | MEGAUSDT | trades | WS | trades_replayable | **configured, disabled** (alt panel 2026-10-13; grade inherits lane 36 once activated and verified) |
| 55 | bybit-mega-perp-depth | Bybit linear perp | MEGAUSDT | depth | WS | market_replayable | **configured, disabled** (alt panel; grade inherits lane 38 once activated and verified) |
| 56 | bybit-linear-universe-snapshot | Bybit v5 REST | all linear symbols + spot pairs | instruments-info pages, spot, tickers | REST daily | raw only | **configured, disabled**; R reference (STANDARDS 4.17) |

## 2026-09-17/18 — the ETH/SOL completeness build (lanes 34-43)

The set had the **cause without the effect**. ETH and SOL liquidations (lanes 26-27)
and open interest (lanes 23-24) have been recorded since 2026-09-08, while all 14
market-data lanes were BTC. So the return response to an ETH liquidation was not
computable, and neither was dOI against return for two of the three symbols.

Worse, liquidations trigger off **mark price**, which was collected for BTC only -
the trigger variable for the ETH/SOL liquidations already on disk did not exist.
Lanes 34-35 close that first and cost under 0.1 GB/day; lanes 36-43 give both symbols
a price series on the same venues whose liquidations are already recorded, so an event
study shares the venue, the book and the clock.

**Status 2026-09-18: lanes 34-35 are LIVE (since 2026-09-17 20:48Z). Lanes 36-43
are CONFIGURED but NOT YET COLLECTING** - they start at the next runner redeploy,
because the ops runner reads its config only at startup. Until then they have no
raw dirs, and `archive-offload-cold` logs an hourly `missing_lane_dir` warning for
each; that is expected and clears on redeploy.

Grades above were inherited from the BTC lane of the same venue+type when the lanes
went in, and were **confirmed by the first curated completeness check on 2026-09-19**
(readiness check for the multi-venue cascade study): every replayable raw run of all ten
lanes since the 2026-09-18 11:11Z redeploy is in curated, raw replayable events =
curated rows exactly (ratio 1.0000 on each lane: Bybit ETH/SOL trades 3,534,748 /
976,728, depth 3,512,256 / 3,418,137; OKX ETH/SOL trades 2,393,529 / 440,958, depth
1,053,180 / 1,046,729; Binance ETH/SOL funding 29,676 / 29,673), zero quarantined
events, zero non-replayable runs (61-65 scored runs per lane, only the open live run
unscored). The **I/O-ceiling re-test passed** in the same pass: across all 26
websocket/REST market lanes the post-redeploy quarantine ratio is 0.0000 except
`coinbase_trades` at 0.0001 (62 events), and the only non-replayable runs are the
pre-existing Coinbase/Kraken `trade_id_gaps` pattern (3-8 runs/day since before the
build) plus one Bybit BTC perp `excessive_clock_skew` run - no `high_quarantine_ratio`
finding anywhere, so the 2026-06-08 slow-drive failure did not resurface. History
starts 2026-09-17 20:48Z for lanes 34-35 and 2026-09-18 11:11Z for lanes 36-43; there
is no earlier ETH/SOL market data in the plant and none can be obtained retrospectively.

**Consumer caveat found in the same check - Bybit BTC trades:** curated
`trades_replayable/source=bybit/instrument=BTCUSDT` holds BOTH the spot lane
(`bybit_trades`) and the linear-perp lane (`bybit_perp_trades`) in one partition
(2026-09-18: 2,583,145 perp + 762,498 spot rows) with no distinguishing column other
than `source_run_path`. Raw never mixes (STANDARDS 4.x), but the curated partition key
does; readers must split on `source_run_path` until the partition layout is fixed
(ROADMAP open item). ETH/SOL are unaffected (no Bybit spot lane), OKX is unaffected
(`BTC-USDT` vs `BTC-USDT-SWAP`), and `market_replayable` is unaffected (`BTC-USDT` vs
`BTC-USDT-PERP`).

Capacity note: the cold tier moved G: -> `I:\market_archive_cold` (KNOWLEDGE-DEEP-A,
mirrored to J:) on 2026-09-17, taking runway from ~9 days to ~389 at the post-expansion
rate. Concurrency cap went 37 -> 45 in both runner scripts.

Grades: **A** replay-validated, curated complete vs raw, usable as-is with the
caveats below. **B** captured and structurally validated but not gap-proof
(`none_native`), or coarse cadence. **C** captured, verdict/contract unresolved.
**R** raw-only reference data, not replayable.

## Caveats that apply to everything

- **Dedupe at read time** by `(source, product, trade_id)`; where no id exists
  (MEXC) by `(exchange_time, price, size, side)`.
- **Availability clock is `received_at`**, never `exchange_time`.
- **Segment rotation** costs a median 9–21 s of events per 30-minute segment on most
  WebSocket lanes and 35 s on `coinbase_depth` (0.5–2.2 % of wall time; measured over
  7 days on 2026-12-18; the older ~5–8 s figure was too low). `binance_perp_trades`
  (REST aggTrades by id) is gap-free across rotations.
- **Incident holes:** 2026-06-17..24 (disk full), 2026-07-05 11:00–17:00Z
  (all venues), 2026-07-11 07:00–15:50Z (Binance REST lanes); later ones are in
  [Coverage gaps on record](#coverage-gaps-on-record-2026-12-18-audit).
- **Curated completeness:** trades lanes repaired 2026-09-08 to ≥ 99.93 % of raw;
  depth lanes repaired 2026-09-09/10 (see ROADMAP); the manifest's "ready" label
  still reports standards v10 and is not a completeness certificate.
- **Coverage starts 2026-06-08/10** for market lanes; earlier history is the
  read-only `D:\market_archive` (not merged).

## Coverage gaps on record (2026-12-18 audit)

Permanent gaps found by the read-only 2026-12-18 audit (scans 20:40-21:05 UTC). Nothing
was written in these windows, or it was written and quarantined; none of it is a
retention loss. Raw for 2026-09-14..12-06 is complete on the cold tier (0 of 3,843
active lane-days without runs); the 2026-12-08 "retention wipe" claim was a false
alarm (see ROADMAP, 2026-12-18 audit). Sizes are from run-dir names, per-run
`replay_summary.json` event times and `job_runs.jsonl`; "per lane" ranges are min-max
over the lanes named.

| UTC window | Lanes | Hole | Cause |
| --- | --- | --- | --- |
| 2026-09-11 06:10 -> 16:21 | 28 | 9.7-10.2 h | normalized-tree migration incident |
| 2026-09-13 11:23 -> 23:57 | Binance REST lanes | crash-loop shells (181-277 runs that day vs 48) | fapi outage (ROADMAP 2026-09-17 finding) |
| 2026-09-20 07:20 -> 10:32 | 38 | 1.6-3.2 h | runner PowerShell memory incident |
| 2026-10-05 20:12 -> 20:26 | 26 | 5.4-10.6 min | network errors in 27 jobs; cause not identified (added 2026-12-25) |
| 2026-10-06 05:43 -> 11:38 | websocket trades lanes; `binance_depth`, `bybit_depth`, `okx_perp_depth_solusdt` | 143 trades runs quarantined (1,130,947 events); depth without venue time 274 / 196 / 170 min | Windows "Optimize Drives" defragmenting G: (added 2026-12-25) |
| 2026-10-06 23:32 -> 10-07 13:38 | 41 | 13.6-14.1 h | 2026-10-06/07 outage (ROADMAP 2026-10-24 finding) |
| 2026-10-21 01:40 -> 01:54 | all | 14 min | bugcheck + update restarts |
| 2026-10-27 03:38 -> 03:57 | 37 (all active) | 17.8-18.5 min | box-wide DNS failure (added 2026-12-25) |
| 2026-11-02 17:54 -> 18:26 | 37 (all active) | 32.0-32.7 min | no error rows in the job ledger; cause not recorded (added 2026-12-25) |
| 2026-11-12 15:47 -> 16:03 | all | 2.8-6.6 min | OI v20 restart, then a PC crash |
| 2026-11-12 22:26 -> 23:00 | all | 27.7 min + 6.3-10.1 min | planned shutdown + two update restarts |
| 2026-11-13 01:59 -> 02:05 | all | 5.5 min | power-off by the OS |
| **2026-11-16 ~18:30 -> 11-17 00:55** | **all collector lanes** | **6.0-6.4 h** (event holes 361-381 min on the reference lanes; run-start gaps 386-416 min on all 39 segment lanes; `deribit_options` 218 snapshots that day) | base Python 3.12 runtime broken (`No module named 'encodings'`), then an installer-initiated reboot; the runner could not start until 00:55 |
| 2026-11-20 11:19 -> 11:33 | 43 jobs with DNS errors | 13.3 min on the reference lanes | box-wide DNS failure |
| 2026-11-22 18:00 -> 18:42 | all | 7.4 + 3.6 + 12.5 min | three OS-upgrade restarts |
| 2026-11-28 10:27 -> 10:53 | 43 jobs with DNS errors | 25.9 min on the reference lanes | box-wide DNS failure (restart-loop run dirs on the liquidation lanes) |
| 2026-12-11 12:24-13:41 and 20:18-23:53 | 16 websocket trades lanes; `binance_depth`, `binance_depth_usdc` | 91 trades runs quarantined `excessive_clock_skew` (3-8 per lane, receive lag up to ~900 s) = curated trades holes; Binance spot depth without events for 117.5 / 112.8 min of 20:32-23:18 | evening window: Windows "Optimize Drives" defragmenting G: (event log: 20:30-23:31 UTC; found 2026-12-25, G: is out of that schedule now). Midday window: cause not identified |
| 2026-12-15 09:04 -> 09:43 | `deribit_options` | 7 consecutive empty snapshots | Deribit HTTP 503 |
| 2026-12-25 01:43 -> 02:45 | `binance_depth`, `binance_depth_usdc`, `bybit_depth`, busy trades lanes | about 12 / 10 min of Binance spot depth beyond the normal border holes, one 217 s `bybit_depth` hole, 8 trades runs quarantined (raw kept) | three heavy disk jobs at once (archive copy, a read-only review of this archive, nightly backup); the share of each is not known |
| 2026-12-25 10:55 -> 11:02 | `binance_depth`, `binance_depth_usdc`; nine other websocket lanes whose segment ended in those minutes | 413 / 370 s of Binance spot depth; 56-238 s on `hyperliquid_perp_trades_sol`, `bybit_perp_trades`, `okx_perp_trades`, `bybit_perp_depth_solusdt`, `okx_perp_depth`, `okx_perp_depth_ethusdt`, `bybit_trades`, `okx_depth`, `coinbase_depth` | closing a segment and starting the next took 1-5 min instead of seconds (process start alone 40-160 s); lanes that were mid-segment lost nothing. Cause not identified; excluded: latency of the G: and C: disks (no request over 0.35 s that hour), virus scan, Windows update, network |

Per-lane caveats from the same audit:

- `binance_trades` (spot BTCUSDT): 915,664 trade ids missing in 14 days (1.18 %), in 43
  runs quarantined for `trade_id_gaps` (3.70 M captured events kept out of curated);
  worst day 2026-12-05 (369,108 ids). Smaller on `binance_trades_usdc` (11 runs /
  3,587 ids), `coinbase_trades` (35 / 35,996), `kraken_trades` (21 / 1,370). The gaps
  coincide with receive lag in bursts. Cause (2026-12-25): the collector's own 20 s ping
  timeout closed the socket while it was behind and dropped the unread backlog; 60 s
  since then, see `docs/HISTORY.md`.
- `okx_perp_trades*` and `bybit_perp_trades`: the same cuts, **inside runs marked
  replayable**, because the verdict of these lanes cannot see a hole. Measured on
  2026-12-05 only: 3.51 M OKX ids (BTC 2.01 M, ETH 1.49 M; counted on OKX's own dense
  trade ids) and 923 s of Bybit BTC perp. The total over all days is not known.
- `deribit_options`: 281-285 snapshots per UTC day against 288 (mean 283.3 over 14 days).
  Structural: the job is rescheduled 300 s after it finishes, so the real period is ~305 s.
- `deribit_options`, field `open_interest`: since 2026-11-10 it is the value of 8 hours earlier, for all
  options and futures (Deribit release 10.11.2026; the payload has no flag for it). Checked 2026-12-26
  against the options tape: BTC options frozen on 2026-11-10 from about 10:00 to 17:00 UTC, then 8 h late
  (first seen 18:04 UTC); BTC and ETH options 8 h late on 2026-12-01..04. Join it at snapshot time minus
  8 h. Volume of late-published Block RFQ trades is in `volume_delayed`, not in `volume`.
- `hyperliquid_universe_positions`: 11 holes of 3.2-7.0 h (09-17, 09-19, 09-20, 09-23,
  10-13, 10-21, 11-02, 11-12, 11-13, 11-16, 11-22); cause not investigated. Rows per sweep
  vary 7,640-24,965 over 12-05..12-18 (upstream).
- `binance_perp_open_interest_*`: curated missing 41/44/46 event dates (BTC/ETH/SOL)
  between 2026-09-03 and 11-11; raw present on the cold tier; clean since 2026-11-12.
- `okx_perp_liquidations`: see lane 28 (39.3 % of detail rows quarantined as late).
- `hyperliquid_wallet_flow`: curated duplicates, see lane 31.
- `bybit_perp_liquidations_solusdt`: run `20261212_000601` has no closing summary and
  the next run started 01:05:56Z on 2026-12-13; whether events between 2026-12-12T23:18Z
  and 12-13T02:16Z were missed is **not verified** (other liquidation feeds were quiet).
  Run `20261214_001842` is complete on the hot tier only (the cold copy is a truncated
  prefix; see the ROADMAP Decision queue).
- Not checked: cold runs older than 14 days for missing `replay_summary.json`; the
  per-lane event-time size of the 2026-11-15 Binance REST TLS burst.
