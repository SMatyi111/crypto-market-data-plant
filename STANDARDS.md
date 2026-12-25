# Data Standards

`STANDARDS_VERSION = 20`

> **v20 (approved and deployed 2026-11-12):** Binance open-interest replay
> validates per-product receipt order. Original venue-time regressions remain
> visible as diagnostics, not proof of capture reordering. Both clocks and row
> order are preserved. Funding's exchange-time gate is unchanged. See the
> open-interest channel contract below. No historical re-score or repair is
> included; quarantined runs retain their existing disposition. Fresh forward
> promotion verification is recorded separately from runner deployment.

> **v19 (2026-10-08, offline implementation; live flags still point at a spent lease):** the
> optional Bybit evidence manifest adds `raw_accounting`, `terminal_wait_seconds`
> and `terminal_timing_ms` (section 4.16, "Streamed raw accounting and terminal
> stage diagnostics"). The `raw_files` hashes now come from the raw sink's
> streamed account of the bytes it wrote, checked against the closed files'
> sizes at terminal instead of rereading every raw file inside the two-second
> publication wait; the offline verifier still rereads and rehashes every file.
> `raw_files` shape, admission rules, raw/clean schemas, curation and replay
> verdicts are unchanged. Earlier v1/v2 manifests remain readable.
>
> **v18 (2026-10-06):** the Hyperliquid wallet-flow lane also collects TWAP slice
> fills from `userTwapSliceFills` (`raw_type="userTwapSliceFills"`), which
> `userFillsByTime` never returns. `replay_wallet_flow_run` now orders per
> (wallet, endpoint stream) instead of per wallet. Row schema and partitions are
> unchanged. See section 4.7, "TWAP slice fills".
>
> **Compatible lane addition (2026-10-06; within v16, no version bump):**
> owner-approved Hyperliquid public WebSocket `trades` lanes (BTC/ETH/SOL perps)
> keeping the `users` [buyer, seller] wallet pair on every print. They reuse the
> v2 `trades` row, partition contract and the existing `none_native` stream
> verdict (4.3); wallet identity lives in `metadata`. See section 4.15.
>
> **v16 (2026-09-27, offline implementation; not activated):** bounded optional
> journal budgets and disk-headroom checks (section 4.14). Default 64 MiB cap,
> unchanged 1 MiB queue and evidence-off live configuration. Additive resource
> metadata; earlier v1/v2 manifests remain readable.
>
> **v15 (2026-09-24, offline implementation; not activated):** optional Bybit
> BTC linear ticker, contract and funding reference evidence (section 4.13).
> Adds sidecar version 2 only when explicitly enabled; raw/clean and curation
> contracts stay unchanged. No new scheduler lane, socket or live option.
>
> **v14 (2026-09-22, offline implementation; not activated):** optional Bybit
> BTC linear depth session-evidence sidecar (section 4.12). Default disabled;
> existing raw/clean schemas, curation and replay verdicts unchanged. When opted
> in, raw receipt UTC is taken before decoding, with a private monotonic binding
> stored only in the sidecar. A session-admission result is not economic admission.
> No live configuration or deployment is included in this change.
>
> **v13 (2026-09-10, owner decision):** the **hot-path normalized Parquet layer
> (section 2.2) is retired.** `normalized_parquet: false` is set on every
> collector lane in the live and example configs (20 enabled lanes were still
> writing; the Binance spot trades, Binance REST, wallet-flow and text lanes were
> already off). Section 2.2 becomes optional-per-lane, default off; nothing in
> the plant reads that tree (curation runs raw -> replay -> curated), and it had
> grown to 229 GB / 15.4 M files on G: at ~2.4 GB/day. The existing tree is to
> be verify-moved to the cold tier (owner step, pending), not deleted. Same
> change: the OKX liquidation lane's live stale gate `max_delay_ms` goes from the
> 900 s default to 3600000 ms so venue-delayed details reach `clean/` (4.10).
> Both live since the 2026-09-10 15:06 local redeploy. Raw, curated,
> quarantine, manifests and every verdict are unchanged.
> **v12 (2026-09-10, owner-gated):** replay verdict for the **`liquidations`**
> channel (section 4.10). Liquidation runs are scored by `replay_liquidations_run`
> instead of the trades-stream verdict, which was wrong for this channel in two
> venue-driven ways: OKX `liquidation-orders` interleaves every swap on the
> venue, so global exchange-time order is meaningless, and OKX delivers details
> late and in batches (rows up to ~15 min after `exchange_time`, backward steps
> even per product). The gate is now what the capture can vouch for: row shape
> (`channel == "liquidations"`), finite positive `price`/`size`, and
> `received_at` present and monotonic. Venue delivery lag and per-product
> exchange-time reorders are RECORDED (`informational_findings`,
> `delayed_delivery_count`, `max_delivery_delay_ms`, `non_monotonic_count`) and
> never gate. `excessive_clock_skew_count` is 0 by construction on this mode;
> `mode = "liquidation_stream_none_native"`. `received_at` is the availability
> clock for research on this channel. Bybit per-symbol day-runs keep passing;
> the OKX all-swap day-runs become replayable with the lag on record. Trades,
> depth, funding, OI, text and wallet-flow verdicts unchanged; liquidation
> lanes stay raw-only (no promoter), so no curated dataset changes.
> **v11 (2026-09-02, owner-approved):** new **`open_interest` dataset** — the
> Binance USDT-M `/fapi/v1/openInterest` metric lane (`binance_perp_open_interest/`,
> §4.5) is now curated to `curated/research/open_interest` through the standard
> quarantine → promote chain (scored by `replay_funding_run`, v10 rule). Rows keep
> the §1 event shape with `price = None` (all-null, so absent from the Parquet) and
> the contract count in `size` + `metadata.open_interest`; partitions
> `schema_version=v2/source/instrument/event_date` like `funding`. Each symbol lane
> writes its own raw dir `binance_perp_open_interest_<symbol>/` (`source_suffix`);
> the un-suffixed `binance_perp_open_interest/` is the pre-v11 shared dir, drained
> by its own quarantine/promote pair. `replay_funding_run` checks OI ordering
> **per product**, so the merged runs that shared dir produced on 2026-09-02 are
> curated correctly (rows partition by instrument). The research manifest's lane
> parser now matches multi-token dataset names, so the lanes appear in the lanes
> view. No change to existing datasets.
> **v10 (2026-09-02):** replay verdict for the Binance `open_interest` metric
> lane (§4.5, "Open-interest channel"): `replay_funding_run` scores OI rows on
> `size` (finite, ≥ 0) and requires `price` to stay `None`; failures are the new
> `invalid_open_interest` finding. Before this the OI rows were scored on
> `price` — `None` by contract — so no OI run could ever be replayable (245/245
> live runs `invalid_mark_price`). `backfill-trades-replay --funding` can now
> re-issue funding-family summaries. No schema, partition or dataset change;
> funding rows are scored exactly as before.
> **v9 (2026-08-17):** the Hyperliquid wallet-flow lane (§4.7) gets its own replay
> verdict, `replay_wallet_flow_run` (`mode="wallet_flow_none_native"`): structural
> ordering is checked **per wallet** (`metadata.wallet`), not globally — a run
> legitimately interleaves cohort wallets whose poll windows sit at different
> depths after an outage or per-wallet error recovery, so the generic stream
> scorer's global monotonicity failed every catch-up run; rows missing wallet
> metadata now fail the run (`missing_wallet_metadata`). The scorer's clock-skew
> default is resume-window-sized (90 days) to match the lane's capture gates.
> Capped `userFillsByTime` responses now **page forward** (consume fills strictly
> older than the newest returned timestamp and advance the per-wallet high-water)
> instead of emitting nothing for that wallet. No other lane's schema, partition,
> or replayability semantics changed.
> **Compatible lane addition (2026-08-17; within v9):** owner-approved
> `hyperliquid-leaderboard-snapshot`, a **raw-only reference lane** (daily
> point-in-time leaderboard archive for adaptive cohort selection) with a
> lighter contract — no clean/quarantine/promotion chain and no replay verdict.
> See §4.8.
> **v8 (2026-07-16):** adds the **text-capture lanes** (`text-rss`, `text-reddit` —
> ROADMAP item 15, owner-approved 2026-07-13): a new **`text` dataset** with its own
> raw root (`raw/text/<lane>/…`), curated target (`curated/research/text`), envelope
> schema, and replay verdict (`replay_text_run`, `mode="text_poll"`,
> `gap_detection="none_native"`) — see §4.6. Raw text only at capture — no
> capture-time NLP or filtering; per-row envelope `source`, `source_id`, `source_ts`
> (platform-claimed), `ingestion_ts` (plant clock, **authoritative**), poll
> metadata, untouched raw payload; dedup key `(source, source_id, content_hash)`
> with edits retained as new rows. No change to the existing market/trades/funding
> schemas, partitions, or replayability semantics.
> **Compatible lane addition (2026-08-09; no version bump):** owner-approved
> Hyperliquid public wallet-flow capture reuses the existing `trades` row and v2
> partition contract. Public wallet identity, frozen cohort rank, fill/order ids,
> fee/PnL fields and the prospective boundary live in `metadata`; no schema,
> partition, or replayability definition changed. See §4.7.
> **v7 (2026-06-12):** baseline-audit fixes that widen contract-visible surfaces
> (no change to Parquet schemas or partition layout). (1) The manifest `lanes`
> view now covers **perp lanes** (venue `<venue>_perp`) and the **`funding`**
> dataset — previously absent — and its lane-level `gap_detection` vocabulary
> gains **`checksum`** (Kraken depth was mislabeled `sequence`) and **`unknown`**
> (no replay evidence; never assume provable), latched to the WORST class the
> lane has produced (§6). (2) The live quality gate gains reasons
> `invalid_trade_price` / `invalid_trade_size` (trades-channel prints mirroring
> the §4.2 promotion bar; the generic `non_positive_price`/`negative_size` now
> apply to non-trades channels only) and `subscribe_replay` (venue-replayed
> prints quarantined unless the run's sequence cursor proves them new — §5).
> (3) Raw durability text corrected to the deployed batched-fsync posture
> (§2.1: process-kill-proof; power loss can cost ≤1 batch and a torn tail).
> **v6 (2026-06-11):** catches the contract up to the lanes that went live 2026-06-09/10.
> (1) **OKX** spot + linear-perp lanes: `books` depth proves continuity via a **linked
> chain** — `prevSeqId(N) == seqId(N-1)`, validated by equality instead of `delta == 1`
> (`mode="stream_snapshot_chain"`) — and is tagged `gap_detection="sequence"` (provable;
> a broken link blocks promotion); OKX trades are `none_native` (§4.4). (2) **Binance
> USDT-M perp via REST polling**: aggTrades = `sequence` (dense aggregate-trade id,
> persisted resume cursor), depth = per-poll full-book snapshots (`none_native`), plus a
> new **`funding` dataset** (premiumIndex mark/index/funding-rate metric, `none_native`)
> curated to `curated/research/funding` (§4.5). (3) Perp lanes are tagged
> `perp:<venue>:<symbol>` and write to `<venue>_perp_<dataset>` lane directories.
> (4) MEXC verified against live frames and enabled. (5) Retention: aged raw runs are
> verify-moved to a cold tier by the `archive-offload` job (§7). No change to existing
> v2 Parquet schemas or partition layout.
> **v5 (2026-06-03):** in-stream-snapshot depth replay now handles **multiple snapshot
> anchors per run**. Stream-snapshot venues (Coinbase/Bybit/Kraken) re-snapshot mid-run
> by design (reconnect/resync); replay re-anchors at each `snapshot` and validates each
> sub-book independently instead of rejecting the run. The single-anchor requirement is
> replaced by "run must start with a snapshot" (`multiple_snapshot_anchors` /
> `snapshot_not_first_event` retired; new `run_does_not_start_with_snapshot`). Kraken
> additionally gets a **depth-bounded book** (`book_depth=10`): the worst level past the
> subscribed depth is evicted (Kraken drops it without a delete) so the CRC32 matches.
> This is what makes Coinbase/Bybit/Kraken depth promotable to curated. No on-disk
> schema or partition change — replay/curation semantics only.
> **v4 (2026-06-01):** normalized + curated Parquet gained an `instrument=` partition
> (the sanitized canonical symbol) via a Parquet `schema_version` `v1`→`v2` cutover —
> data is now pullable by `(venue, instrument, event_date)`. Existing `v1` data is
> untouched; new writes go to `schema_version=v2/source=…/instrument=…/event_date=…`.
> The resolved `InstrumentRef` detail moved to an `instrument_ref` column. (Note:
> `STANDARDS_VERSION` and the Parquet partition `schema_version` are different numbers
> — the latter is `v2`.)
> **v3 (2026-06-01):** Kraken `book` depth moved from `none_native` to a provable
> `checksum` guarantee — its per-frame CRC32 is now validated against the
> reconstructed top-10 book (BTC/USD), so a dropped/corrupted update is detectable
> and blocks promotion.
> **v2 (2026-06-01):** Bybit spot `orderbook` depth moved from `none_native` to a
> provable `sequence` guarantee — its `data.u` increments by exactly 1 per message
> (verified live), so dropped messages are now detectable and block promotion.

This is the contract for what the crypto market-data plant produces and what
"replayable / research-ready" means. It describes the system **as it actually
behaves today**, not the aspiration — anything not yet implemented is called out
under **Roadmap** so downstream tools don't key off guarantees that don't exist.

If you change a schema, a partition layout, or the definition of "replayable",
bump `STANDARDS_VERSION` and update this file in the same change.

---

## 1. Datasets

Three normalized **market** datasets, each collected per (venue, market,
instrument) lane (a fourth, non-market `text` dataset is specified in §4.6):

| Dataset  | Channel  | Normalizer(s)                                  | Curated target            |
| -------- | -------- | ---------------------------------------------- | ------------------------- |
| `depth`  | order book diffs / snapshots | `BinanceDepthNormalizer`, `CoinbaseDepthNormalizer`, `BybitDepthNormalizer`, `KrakenDepthNormalizer`, `MexcDepthNormalizer`, `OkxDepthNormalizer` (+ Binance USDT-M REST snapshot polling) | `market_replayable`  |
| `trades` | trade prints     | `BinanceTradeNormalizer`, `CoinbaseTradeNormalizer`, `KrakenTradeNormalizer`, `BybitTradeNormalizer`, `MexcTradeNormalizer`, `OkxTradeNormalizer`, `HyperliquidWalletFillNormalizer`, `HyperliquidTradeNormalizer` (+ REST polling lanes) | `trades_replayable` |
| `funding` | perp funding / mark-price metric | Binance USDT-M `premiumIndex` REST poll (native dict passthrough) | `funding` |
| `open_interest` | perp open-interest metric (contract count in `size`, `price` None) | `BinanceOpenInterestNormalizer` (Binance USDT-M `/fapi/v1/openInterest` REST poll) | `open_interest` |

Venues live today: **Binance** (spot USDT + USDC depth + trades; USDT-M perp trades +
depth + funding via REST polling — §4.5), **Coinbase** (trades + depth), **Kraken**
(trades + depth), **Bybit** (spot + linear perp, trades + depth), **MEXC** (trades +
depth; the only **protobuf-transport** venue, verified against live frames 2026-06-09 —
see §4.3), **OKX** (spot + linear perp, trades + depth — §4.4), and
**Hyperliquid** (frozen public-wallet BTC/ETH/SOL perp fills — §4.7; public WS
BTC/ETH/SOL perp trade tape with buyer/seller wallets — §4.15). Perp lanes are tagged
`perp:<venue>:<symbol>` and write to their own `<venue>_perp_<dataset>` lane
directories, so perp never mixes with spot.

> **Gap-detection class differs by feed, not just by venue.** Three classes, tagged
> per lane as `gap_detection` in the manifest (§6):
>
> - **`sequence`** — a per-message id proves gaplessness, either as a dense counter
>   (§4.1/§4.2) or a linked chain (§4.4): Binance depth/trades (spot), Binance USDT-M
>   perp aggTrades (dense aggregate-trade id — §4.5), Coinbase trades, **Kraken
>   trades** (`trade_id` is a dense per-pair counter), **Bybit `orderbook` depth**
>   (`data.u` increments by exactly 1 per message; spot + linear), and **OKX `books`
>   depth** (`prevSeqId`/`seqId` linked chain, validated by equality — §4.4).
> - **`checksum`** — a per-frame CRC32 over the reconstructed book proves integrity,
>   so a dropped/corrupted update is caught (§4.3): **Kraken `book` depth**.
> - **`none_native`** — no usable integrity signal, so `replayable` means
>   *structurally clean*, **not** gap-proof: Coinbase depth (`level2_50`), **Bybit
>   trades** (`publicTrade`, whose trade id is a UUID; spot + linear), **OKX trades**,
>   **both MEXC lanes** (aggregated-deals trades carry no per-trade id; limit-depth
>   pushes independent full books whose `version` is metadata-only — see §4.3), and
>   the **Binance USDT-M perp REST `depth` + `funding`** lanes (per-poll snapshots /
>   metric rows — §4.5), and Hyperliquid public wallet fills (§4.7).
>
> `sequence` and `checksum` are both **provable** (consumers can rely on
> completeness); `none_native` is best-effort. Two lanes of the same dataset can
> have **different** classes (e.g. Bybit depth `sequence` vs. Kraken depth `checksum`
> vs. Coinbase depth `none_native`), so key off the tag, not the dataset name.

---

## 2. On-disk layout

### 2.1 Raw + per-run working set

A collector "run" is one segment directory:

```
<output_root>/<source>/<YYYYMMDD_HHMMSS>/
  raw/messages.jsonl[.N]    # every WS frame, append-only, flush per line / batched fsync, size-rotated
  clean/events.jsonl        # normalized events that passed the live quality gate
  quarantine/events.jsonl   # normalized events that failed, each with a "reasons" list
  metrics/summary.jsonl     # streamed run metrics (partial rows + a final row)
  metrics/replay_summary.json  # the curation verdict (see §4)
```

`<source>` is the lane directory:

- `binance_depth`, `binance_trades`, `coinbase_trades`, `coinbase_depth`,
  `kraken_trades`, `bybit_trades`, `bybit_depth`, `kraken_depth`, `mexc_trades`,
  `mexc_depth`
- Per-instrument lanes append a sanitized suffix: `binance_trades_ethusdt`, etc.
  (`--source-suffix`; empty preserves the legacy single-symbol layout).

The `YYYYMMDD_HHMMSS` prefix is the run's start time. The first 8 chars
(`YYYYMMDD`) are the **run day** used by the manifest. With
`--rotate-at-midnight`, a run ends at the UTC day boundary so a run dir never
straddles two days. A lane configured with the data-arrival watchdog
(`CollectorConfig.idle_timeout_seconds`) also ends a run cleanly if the feed goes
silent-but-connected — the run still finalizes (metrics + replay summary) and the
worker opens a fresh segment (see the watchdog note in §4).

**Durability:** raw/clean/quarantine JSONL is **flushed per line, fsynced in
batches** (default every 64 events or 200 ms, whichever first; per-event fsync
remains available per lane via `fsync_interval_events: 1`). Per-line flush means a
hard **process kill loses nothing** and never leaves a torn line. The weaker bound
is **power loss / OS crash**: up to one un-fsynced batch can vanish and the page
cache may persist a torn final line — readers that rebuild from raw must tolerate
a torn tail. (This batched posture replaced per-line fsync on 2026-06-09: per-event
fsync latency capped hot lanes below the feed rate, growing a received_at backlog
that tripped the clock-skew gate.) Raw remains the source of truth you rebuild
from. The normalized Parquet layer buffers up to `batch_size` (100) rows in
memory, so on a hard kill it can briefly lag raw by up to ~100 events. Rebuild
normalized from raw if they disagree.

### 2.2 Normalized Parquet (RETIRED 2026-09-10, v13 - optional per lane, default off)

**Status:** no lane writes this layer any more (`normalized_parquet: false` on every
collector lane since v13, live 2026-09-10 15:06; the runner applies the flag
centrally at dispatch; last file written 15:06:02). It
was a live, pre-curation convenience copy whose data nothing in the plant or in
any study consumed (the `research-manifest` job counts its files per day and
`cleanup` scans it for zero-byte parquet - stats only, both fine on an empty
tree, both made tolerant of files vanishing under them while it is moved);
curation is raw -> replay verdict -> curated (2.3). **The history lives on the
cold tier:** `D:\market_archive_cold\normalized\market` (11,346,201 files /
197.9 GB) and `...\trades` (4,085,440 files / 31.7 GB), robocopy /MOVE'd from G:
on 2026-09-10/11 with FAILED 0 (logs in `ops/`); nothing of it remains on G:.
Coverage of that history: 2026-06-08 .. 2026-09-10 15:06 for the lanes that
wrote it (see the per-lane `normalized_parquet` flags in the configs for the
lanes that stopped earlier).
A lane can opt back in per lane (`normalized_parquet: true`), which resumes
writes in the layout below. The layout is kept for readers of the history:

```
<archive>/normalized/{market,trades}/
  schema_version=v2/source=<venue>/instrument=<canonical>/event_date=<YYYY-MM-DD>/part-*.parquet
```

(`market` holds depth.) Written live as the run collects; only clean events land
here. `<instrument>` is the **sanitized canonical symbol** (`BTC/USDT` → `BTC-USDT`),
falling back to the venue product then `unknown` when an instrument can't be
resolved. The resolved `InstrumentRef` detail is kept in an `instrument_ref` column.
Legacy `schema_version=v1` data (no `instrument=` level) predates the cutover and is
left in place — read both if you need history across the boundary.

### 2.3 Curated Parquet (replayable only)

```
<archive>/curated/research/{market_replayable,trades_replayable}/
  schema_version=v2/source=<venue>/instrument=<canonical>/event_date=<YYYY-MM-DD>/part-*.parquet
  _promotion_index.jsonl
```

Only runs whose `replay_summary.json` says `replayable: true` are promoted here.
**This is what an analyst should read** — pull by `(venue, instrument, event_date)`
straight off the path. `_promotion_index.jsonl` records each promoted run
(`run_path`, `promoted_rows`, `promoted_at`). The index is append-only and may
hold more than one row per `run_path`: a later row supersedes earlier ones
(readers keep the latest `promoted_at`). Rows written by the
`repromote-short-runs` repair carry `repromoted: true` (or
`removed_not_replayable: true` with `promoted_rows: 0`), `previous_promoted_rows`
and `removed_rows`; the curated part-files of the superseded promotion are gone,
so the dataset itself never holds two copies of a run.

### 2.4 Quarantine

```
<archive>/quarantine/market/<src>/...
  _quarantine_index.jsonl
```

Runs that fail replay are moved here so they're out of the promotion path but not
deleted (forensics).

### 2.5 Manifest

```
<archive>/curated/research/manifests/
  research_manifest_latest.json
  research_manifest_latest.md
  research_manifest_<ts>.json   # immutable snapshots
```

See §6.

> **Partition note:** the v2 partition key set is
> `schema_version / source / instrument / event_date` — `instrument` is the
> sanitized canonical symbol, derived per row (canonical symbol → venue product →
> `unknown`). Legacy v1 data uses the 3-key `schema_version / source / event_date`
> set (no `instrument`); a reader spanning the cutover must handle both depths
> (pyarrow hive partitioning extracts each key by name regardless of order/depth).

---

## 3. Event schemas

JSON keys are stable; Parquet columns mirror them (plus the partition columns
`schema_version`, `source`, `instrument`, `event_date` in v2). `None`/null fields
are dropped from Parquet rows. In v2 the row's resolved `InstrumentRef` is stored
under `instrument_ref` (the `instrument` column name is taken by the partition).

### 3.1 `depth` event (`NormalizedDepthUpdate`)

| Field             | Type            | Notes |
| ----------------- | --------------- | ----- |
| `source`          | str             | venue, e.g. `binance` |
| `product`         | str             | venue symbol, e.g. `BTCUSDT` |
| `channel`         | str             | `depth` |
| `event_type`      | str             | `snapshot` / `depthUpdate` (Binance) / `l2update` (Coinbase) / `delta` (Bybit) / `update` (Kraken) |
| `event_time`      | ISO-8601 \| null | exchange event time (UTC) |
| `received_at`     | ISO-8601        | collector receipt time (UTC) |
| `first_update_id` | int \| null     | Binance `U` (sequence window start) |
| `final_update_id` | int \| null     | Binance `u` (sequence window end) |
| `instrument`      | object \| null  | resolved `InstrumentRef` (id, venue, canonical symbol, assets) |
| `bids` / `asks`   | list[[price, size]] | floats; size `0` = remove level |
| `metadata`        | object          | includes `parse_errors` when present |

### 3.2 `trades` event (`NormalizedL3Event`)

| Field          | Type            | Notes |
| -------------- | --------------- | ----- |
| `source`       | str             | venue |
| `product`      | str             | venue symbol (`BTCUSDT`, `BTC-USD`) |
| `channel`      | str             | `trades` |

### Open-interest channel (`channel = "open_interest"`)

Venue-computed contract count, polled over REST (`/fapi/v1/openInterest`).
`price` is deliberately None - OI is a quantity, and carrying it in `price`
would let contract counts leak into price aggregation; the value rides in
`size` and `metadata.open_interest`. Metric lane, none_native, curated via the
funding replayer, which scores `open_interest` rows on `size` (finite, >= 0 -
zero OI is a legal reading) instead of `price`; a missing/invalid reading is
the `invalid_open_interest` finding. (Until 2026-09-02 the replayer scored OI
rows on `price` and every OI run was flagged `invalid_mark_price`.)

**v20 OI observation contract:** `/fapi/v1/openInterest` is present state, not
a sequenced event stream. Three fixed November 10 raw samples had 32/19/26
adjacent venue-time regressions (maximum 1.989/2.121/2.223 seconds), with ordered
receipt clocks and exact raw-to-clean clock agreement. This establishes that
the returned timestamp can regress; the venue's internal cause is unknown.

- For OI-only runs the replay mode is `open_interest_receipt_order_none_native`.
  Require finite nonnegative size, absent price, Binance futures source and a
  matching nonempty product/instrument identity, explicit timezone-aware venue
  and receipt clocks, nondecreasing receipt order per product, and the existing
  absolute clock-skew limit (default 60 seconds). No receipt jitter allowance.
- The legacy `non_monotonic_count` still counts venue timestamps below the
  per-product running high-water. In OI mode these are exposed in
  `informational_findings: ["non_monotonic_event_time"]`; they do not gate replay.
  Receipt regressions gate via `non_monotonic_received_at` and its count. Invalid
  or missing/naive clocks gate via `invalid_timestamp` and `invalid_timestamp_count`.
  Mixed OI/non-OI metric runs fail `mixed_metric_channels`. Funding-only scoring
  retains its previous semantics.
- Do not sort, clamp, replace, or drop source timestamps/rows to obtain a pass.
  Duplicate observations and zero OI remain valid. Curated partitioning still
  follows venue event date; file order is not a global availability order.
  Research decisions must use `received_at` for availability, retaining the
  original venue time as source metadata. Replayability does not prove complete
  capture, novelty, value accuracy, or economic usability.
- Existing summaries/quarantine indexes are not rewritten automatically. A new
  verdict does not override quarantine indexing. Historical recovery requires
  a separate inventoried repair; no such repair is part of v20 deployment.

Binance documents a separate historical-statistics endpoint with periods starting
at five minutes and a last-month window. It cannot recreate missed high-frequency
poll observations or their original receipt times. See the official
[Open Interest and Open Interest Statistics documentation](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data#open-interest).

### Liquidations channel (`channel = "liquidations"`)

Forced closes are **not** trades and get their own channel. The Bybit v5
`allLiquidation` frame is structurally identical to `publicTrade` (batched
`data: [...]`, same `S/T/p/s/v` keys), so routing it through the trade
normalizer silently files liquidations as ordinary prints and corrupts the
trade tape. Any future venue added to this channel must be checked for the same
shape collision. Raw dirs are per symbol (`bybit_perp_liquidations_<symbol>/`,
`source_suffix`) since 2026-09-02: the three Bybit lanes shared
`bybit_perp_liquidations/` and their synchronized segments merged into one
run dir (run dirs are named to the second) — 31 of 135 historical runs and
every post-restart run were mixed-symbol, with at least one torn
`clean/events.jsonl` line from the concurrent appends. The un-suffixed dir is
frozen history.

| field          | type            | value |
| -------------- | --------------- | ----- |
| `channel`      | str             | `liquidations` |
| `event_type`   | str             | `liquidation` |
| `side`         | str \| None     | venue value lower-cased. **Semantics differ from `trades`**: Bybit documents `S` on `allLiquidation` as the side of the *position being liquidated*, not the taker side. The raw token is preserved in `metadata.bybit_liquidation_side_raw`. |
| `price`/`size` | float \| None   | liquidation print price and quantity |
| `trade_id`     | None            | venues expose no liquidation id |
| `sequence`     | None            | no dense counter -> non-sequence (`none_native`) feed, structurally clean but NOT gap-proof (4.3) |
| `received_at`  | ISO-8601        | collector receipt time; **the availability clock and the ordering the plant guarantees for this channel** (4.10) |

**OKX shape differs from Bybit.** `liquidation-orders` is scoped by instrument
TYPE (`instType: SWAP`), so one subscription covers every swap and `product`
varies row to row; the payload is doubly nested (`data[].details[]`); and ids
carry a market suffix, so resolution must use the OKX-specific helper or every
row partitions as `instrument=unknown`. OKX additionally reports `posSide` (the
liquidated side, stated rather than inferred) and `bkPx`/`bkLoss`, kept in
metadata.

**OKX delivery is venue-delayed and batched** (measured on the first all-swap
day-runs, 2026-09-08/09): one push carries `details[]` whose `ts` spread over
minutes, rows arrive many minutes after their `exchange_time` (186 of 11,564
clean rows > 60 s on 09-08, max 898 s; 250 of 6,408 on 09-09), concentrated
in illiquid alt swaps and not clustered in time, and even per product the
exchange clock steps backward (691 steps across 71 products). BTC-USDT-SWAP
itself arrived in order. **The tail is longer than `clean/` shows:** the live
quality gate (section 5, `max_delay_ms` = 900 s on these lanes) quarantined a
further 307 rows of the 09-08 run as `stale_or_clock_skew`, i.e. details
delivered more than 15 min late never reached the clean stream. **v13: the OKX
lane's `max_delay_ms` is 3600000 ms (1 h)** in both configs (owner decision
2026-09-10, live since the 15:06 local redeploy that day); runs before that are
truncated at 15 min, Bybit lanes keep 900 s. The venue tail runs past 1 h as
well (57 rows in the first 1 h 50 min of the first 1 h-gate run); those stay in
quarantine by design. This is how
the venue publishes the channel, not a capture defect; the verdict in 4.10
records what reaches clean and does not fail on it.
Research on this channel MUST use `received_at` as the availability clock and
order events per product, never by global `exchange_time`.

**Binance shape.** `!forceOrder@arr` is one liquidation per frame (no batching)
wrapped in an `o` order object, all-market. It offers several near-synonyms and
the lane commits to `ap` (average fill price) over `p` (limit price) and `z`
(accumulated filled) over `q` (order quantity) - equal on a full fill, divergent
on a partial, i.e. precisely during a cascade. All alternates are kept in
metadata. `S` is the closing order's side (SELL = a long was liquidated), like
OKX and unlike Bybit; no lane derives one venue's convention from another's.

No `buyer_is_maker` is emitted: the taker/maker convention does not apply to a
forced close. Liquidations are **bursty** - long quiet stretches then a cascade
- so lanes should set `rotate_at_midnight` rather than relying on
`segment_count` to finalize runs.

| `event_type`   | str             | `trade` / `match` / `last_match` / `aggTrade` |
| `exchange_time`| ISO-8601 \| null | trade time (UTC) |
| `received_at`  | ISO-8601        | collector receipt time (UTC) |
| `side`         | `buy`/`sell`/null | **aggressor (taker) side**, normalized across venues |
| `price`        | float \| null   |  |
| `size`         | float \| null   |  |
| `trade_id`     | str \| null     | venue trade id |
| `sequence`     | int \| null     | dense per-stream counter used for gap detection (= trade_id where dense) |
| `metadata`     | object          | `buyer_is_maker`, `instrument_id`, `canonical_symbol`, venue extras, `parse_errors` |

**Cross-venue `side` convention:** `side` is always the *aggressor* side. Binance
gives `buyer_is_maker` (maker buy → taker sell). Coinbase gives the *maker* order
side, so the normalizer flips it (maker sell → taker buy). Kraken (`side`) and
Bybit (`S`, capitalized) already give the *taker* side, so no flip — just
case-normalized. `buyer_is_maker` is derived for every venue (taker sold ⇒ buyer
was maker) and the raw venue value is kept in `metadata`
(`buyer_is_maker` / `maker_side`).

---

## 4. "Replayable" — the curation verdict

Every run writes `metrics/replay_summary.json` with at least
`{ "replayable": bool, "findings": [str] }`. Promotion keys off `replayable`.
The exact bar depends on what the feed lets us prove.

### 4.1 `depth` (sequence-bearing — Binance)

`replayable` iff **all** hold:

- `event_count > 0`
- exactly one snapshot anchor, and the update windows bridge it
  (`U`/`u` contiguity over `lastUpdateId`) — no `gaps_detected`, no
  `snapshot_anchor_gap`
- no `reordered_or_duplicate_updates`
- no `invalid_update_ranges` (`u >= U`)

This is a **strong, provable gaplessness** guarantee: the book can be
reconstructed exactly from the snapshot + diffs.

`crossed_book_states` (best bid ≥ best ask) is **reported as a finding for
visibility but does not by itself block promotion** — a transiently crossed book
can be a legitimate venue artifact, and the gaplessness proof above is what the
guarantee rests on. Consumers who require an uncrossed book at every tick should
check `crossed_book_count` in `replay_summary.json` themselves.

### 4.2 `trades` (sequence-bearing — Binance, Coinbase, Kraken; Binance USDT-M perp aggTrades via §4.5)

`replayable` iff **all** hold:

- `event_count > 0`
- `trade_id` (via `sequence`) is monotonic non-decreasing
- no `trade_id` gaps (a dense per-product counter; `delta > 1` ⇒ dropped trades)
- `price` and `size` are finite and positive
- exchange→receipt clock skew within `--max-clock-skew-ms` (default 60 s)

Findings: `non_monotonic_trade_ids`, `trade_id_gaps`, `invalid_prices`,
`invalid_sizes`, `excessive_clock_skew`, `no_events`. Summary
`gap_detection: "sequence"`, written by `replay_trades_run`.

Kraken v2 `trade` joins this class: its `trade_id` is documented as "a sequence
number, unique per book" — a dense per-pair counter — so the same gap proof
applies. (Kraken batches several trades per WS frame; the pipeline fans them out
via `normalize_many`, but each event still carries its own dense `sequence`.)

### 4.3 Gap policy for non-sequence feeds (`none_native`)

Some feeds carry **no usable dense sequence number** — either no per-message
sequence at all (Coinbase `level2_50` depth; Kraken `book` v1) or
only an opaque/UUID id that can't prove `delta == 1` (Bybit spot `publicTrade`,
whose `i` is a UUID and `seq` is shared across batched messages). Gaplessness is
**not provable** from these streams alone.

Policy for any such adapter:

- Its replay summary MUST set `gap_detection: "none_native"`.
- `replayable` is **downgraded** to mean *structurally clean only*: a single
  snapshot, parse-clean events, monotonic timestamps — **not** gap-proof.
- Consumers MUST treat `gap_detection == "none_native"` data as best-effort and
  not assume completeness.
- When gaplessness matters, prefer a feed that exposes a connection- or
  message-level sequence (Coinbase Advanced Trade `sequence_num`, Kraken v2,
  Bybit `u`/`seq`) so the strong guarantee in §4.1/§4.2 applies.

**Live adapter — Coinbase `depth` (`level2_50`).** The public channel is
`level2_50` (verified against the live socket 2026-05-31); the plain `level2` /
`level2_batch` channels now require Coinbase auth, so they are not used. The book
snapshot arrives **in-stream** (`event_type == "snapshot"`, full book in
`bids`/`asks` — ~1.4 MiB, which is why the collector raises the WS max frame size
above the 1 MiB library default; see `CollectorConfig.max_message_bytes`), with no
exchange time, instead of via REST; diff frames (`event_type == "l2update"`) carry
no `U`/`u`. The whole-run verdict (`replay_depth_stream_run`) sets
`gap_detection: "none_native"` and:

`replayable` iff **all** hold:

- `event_count > 0`
- the run **starts** with a snapshot anchor (the first event is a `snapshot`)
- event timestamps are monotonic non-decreasing (the snapshot has no exchange
  time and is skipped from this check)

**Multi-anchor (re-snapshot) handling.** Unlike Binance depth (one REST snapshot +
reconnect-in-place alignment), stream-snapshot venues re-snapshot mid-run *by
design* — on reconnect or periodic resync the venue simply pushes a fresh
`snapshot` frame. So a run legitimately contains several snapshot anchors. Replay
treats each `event_type == "snapshot"` as a **re-anchor**: it reseeds the book
wholesale and begins a new anchored sub-book, and all integrity checks (sequence,
checksum) are applied **within** each sub-book, never across an anchor boundary.
Multiple anchors are therefore expected, not a defect; only a run that does **not**
open on a snapshot is unreplayable.

Findings: `no_events`, `no_snapshot_anchor`, `run_does_not_start_with_snapshot`,
`non_monotonic_event_time`, and (reported but non-gating, as in §4.1)
`crossed_book_states`.

**Live adapter — Bybit spot `depth` (`orderbook.{depth}`) — `sequence` (not
none_native).** Bybit's spot orderbook stream sends a frame-level `type` of
`"snapshot"` (full book) then `"delta"` frames (changed levels only, size `"0"` =
remove). It shares the in-stream-snapshot replay machinery described in this
section, **but** its diff key (`data.u`) increments by **exactly 1 per message**
(snapshot included — verified against the live socket 2026-06-01, 60 consecutive
frames all `+1`). So `replay_depth_stream_run` is called with
`sequence_metadata_key="bybit_update_id"`, which upgrades the lane to a **provable
`sequence` guarantee** (§4.1 class): `mode: "stream_snapshot_sequence"`,
`gap_detection: "sequence"`. The update id and the (cross-symbol, non-dense) cross
sequence are both preserved in `metadata` (`bybit_update_id`,
`bybit_cross_sequence`). Exchange time prefers the matching-engine timestamp
(`cts`) and falls back to the frame timestamp (`ts`).

`replayable` iff **all** hold:

- `event_count > 0`
- the run **starts** with a snapshot anchor
- event timestamps are monotonic non-decreasing
- `data.u` advances by exactly 1 across every event **within each anchored
  sub-book** (a snapshot reseeds the id baseline, so the id jump at a re-snapshot is
  not a gap)

A `data.u` gap *between consecutive deltas of the same sub-book* now **blocks**
promotion (a dropped message means the book can't be reconstructed exactly).
Findings: `no_events`, `no_snapshot_anchor`, `run_does_not_start_with_snapshot`,
`non_monotonic_event_time`, `missing_update_id`, `update_id_gaps` (`delta > 1`),
`non_monotonic_update_id` (`delta <= 0` — reorder/reset), and (reported but
non-gating) `crossed_book_states`. A reconnect yields a second snapshot, which
re-anchors the book; the run stays replayable as long as each sub-book is contiguous.

**Live adapter — Kraken `depth` (`book`) — `checksum` (not none_native).** Kraken's
v2 `book` channel sends a frame-level `type` of `"snapshot"` then `"update"` frames;
`data` is a **list** (one entry per symbol), fanned out via `normalize_many`. Levels
are objects (`{"price", "qty"}`, `qty 0` = remove) flattened to `[[price, size]]`.
There is **no message sequence number**, but every frame carries a CRC32 `checksum`
over the top-10 book (preserved in `metadata.kraken_checksum`). For a pair whose
native `(price, qty)` decimal precision is known (`_KRAKEN_BOOK_PRECISION`; BTC/USD
= `(1, 8)`, from the REST `AssetPairs` `pair_decimals`/`lot_decimals`),
`replay_depth_stream_run` reconstructs the top-10 book from the stored levels and
**recomputes that CRC32 after every event**, requiring it to match — a
dropped/corrupted update diverges the local book and is caught. So a known-precision
pair is `gap_detection: "checksum"`, `mode: "stream_snapshot_checksum"` (a pair
absent from the table falls back to `none_native` — no false validation). The CRC32
spec (verified against the live socket 2026-06-01, snapshot + updates all reproduced):
asks top-10 ascending then bids top-10 descending, each level `price`@price-precision
+ `qty`@qty-precision with the decimal removed and leading zeros stripped. Only
`update` frames carry a `timestamp`; the snapshot has none and is skipped from the
monotonicity check.

**Depth-bounded book.** Kraken maintains a fixed-depth book (the subscribed
`book.{N}`, default 10) and **silently evicts** the worst level once a better one
arrives past depth `N` — it does **not** send a delete for the evicted level. Replay
is therefore called with `book_depth=10` and trims each side to its `N` best levels
after every mutation, so the reconstructed top-10 stays byte-identical to Kraken's.
Without the trim the local book accrues stale deep levels and the CRC32 diverges as
soon as the book churns past the opening snapshot (empirically ~90% of frames in a
5,000-event segment).

`replayable` iff **all** hold:

- `event_count > 0`
- the run **starts** with a snapshot anchor (each mid-run re-snapshot reseeds the
  book and is validated as its own sub-book)
- event timestamps are monotonic non-decreasing
- every event carries a checksum and all match the reconstructed (depth-trimmed) book

A checksum mismatch (or a missing checksum) now **blocks** promotion. Findings:
`no_events`, `no_snapshot_anchor`, `run_does_not_start_with_snapshot`,
`non_monotonic_event_time`, `missing_checksum`, `checksum_mismatch`, and (reported
but non-gating) `crossed_book_states`.

**Live adapter — Bybit spot `trades` (`publicTrade`).** Bybit batches many trades
per WS frame (`data: [...]`), fanned out via `normalize_many`. The per-trade id
(`i`) is a **UUID**, and the only other ordering field (`seq`, the cross sequence)
is shared across batched messages — neither supports `delta == 1` gap detection,
so `sequence` is left `None` and the whole-run verdict (`replay_trades_stream_run`)
sets `gap_detection: "none_native"` and `mode: "trade_stream_none_native"`.

`replayable` iff **all** hold:

- `event_count > 0`
- exchange timestamps are monotonic non-decreasing (the only ordering signal)
- `price` and `size` are finite and positive
- exchange→receipt clock skew within `--max-clock-skew-ms` (default 60 s)

There is **no** `trade_id` gap / monotonicity check. Findings: `no_events`,
`non_monotonic_event_time`, `invalid_prices`, `invalid_sizes`,
`excessive_clock_skew`. Promoted rows still land in `trades_replayable`, so a
consumer that needs provable completeness MUST gate on the lane's
`gap_detection == "sequence"` (Kraken/Binance/Coinbase trades), not just on the
`trades` dataset.

**Transport note — MEXC is protobuf, not JSON.** MEXC retired its JSON websocket
(`wss://wbs.mexc.com/ws`) on 2025-08-04; public market data is now **Protocol
Buffers** on `wss://wbs-api.mexc.com/ws` (the subscription ack and PING/PONG control
frames stay JSON text). It is the only binary-transport venue: the collector decodes a
binary `PushDataV3ApiWrapper` frame into the same payload dict every JSON venue
produces, via vendored generated bindings + the `protobuf` runtime
(`crypto_collector/collectors/mexc.py`, `…/mexc_pb/`; regenerate with
`scripts/generate_mexc_protobuf.py`). The decoded dict — including a `_mexc_decode`
provenance block (schema, proto source, decoder version, frame byte length, SHA-256,
and base64 of the original frame) — is what lands in `raw/messages.jsonl`, so raw stays
a true rebuild source even though the wire bytes were protobuf. The vendored schema
and the classifications below were built from MEXC's published proto + docs and
shipped disabled until **verified against live frames on 2026-06-09 — both MEXC
lanes are now enabled** (v6 changelog item 4;
see `src/crypto_collector/proto/mexc/README.md`).

**Live adapter — MEXC spot `trades` (`aggre.deals`).** Channel
`spot@public.aggre.deals.v3.api.pb@<interval>@<SYMBOL>`. One frame batches several
deals (`publicAggreDeals.deals`), fanned out via `normalize_many`. Each deal carries
only `price`/`quantity`/`tradeType`/`time` — **no per-trade id** — so `sequence` is left
`None` and the whole-run verdict (`replay_trades_stream_run`) sets
`gap_detection: "none_native"`, `mode: "trade_stream_none_native"`. `tradeType` is the
**taker (aggressor) side** directly (`1` = buy, `2` = sell), so no flip is needed;
`buyer_is_maker` is derived. Same `replayable` bar as Bybit spot trades: `event_count >
0`, monotonic exchange timestamps, finite-positive `price`/`size`, clock skew within
`--max-clock-skew-ms`. Findings: `no_events`, `non_monotonic_event_time`,
`invalid_prices`, `invalid_sizes`, `excessive_clock_skew`. Promotes to
`trades_replayable`.

**Live adapter — MEXC spot `depth` (`limit.depth`).** Channel
`spot@public.limit.depth.v3.api.pb@<SYMBOL>@<depth>` (depth 5/10/20). MEXC's
limit-depth stream pushes the **full top-N book on every update** (`publicLimitDepths`
with `asks`/`bids` as `{"price","quantity"}`), so each frame is a complete partial-book
snapshot and is emitted with `event_type="snapshot"`. The whole-run verdict
(`replay_depth_stream_run`, default mode) treats every frame as a re-anchor and sets
`gap_detection: "none_native"`, `mode: "stream_snapshot"`. The per-frame `version` is
preserved in `metadata.mexc_version` as explicit gap-detection metadata but is **not**
used to prove gaplessness: limit-depth frames are independent full books (not a delta
chain), and the `version` is not a verified dense +1 counter — so unlike Bybit
`orderbook` (which IS `sequence`), this stays `none_native`. `replayable` iff
`event_count > 0`, the run starts with a snapshot anchor (always true — every frame is a
snapshot), and event timestamps (the wrapper `sendTime`) are monotonic non-decreasing.
Promotes to `market_replayable`. A future pass could upgrade this lane to a provable
`sequence` guarantee if a dense per-symbol diff id is verified live (the same path Bybit
depth took); the `version` is already captured for that.

> **Bybit keepalive.** Bybit drops idle public connections after ~10 min and
> expects a `{"op":"ping"}` roughly every 20 s. Both Bybit lanes opt into the
> collector's app-level keepalive (`CollectorConfig.ping_message` +
> `ping_interval_seconds=20`), which sends the ping on the open socket every
> interval, concurrently with the receive loop, so a low-volume symbol no longer
> ends its segment early on the idle drop. The pong reply carries no `topic`, so
> the data path drops it (`_should_emit`) and it can't be mistaken for the
> subscription ack. MEXC opts into the same keepalive with its own control frame
> (`{"method":"PING"}` every 20 s; the `{"msg":"PONG"}` reply has no `channel`, so
> `_should_emit` drops it) because MEXC closes a subscribed-but-silent connection after
> ~60 s. Every other venue leaves the keepalive off and relies on the `websockets`
> library's protocol-level ping/pong. All live connects set that library's
> `ping_timeout` to 60 s (default 20 s; since 2026-12-25): the pong waits behind the
> unread frames, so the default cut healthy sockets that were 20 s behind and dropped
> their backlog. Reconnects inside a run are counted in `metrics/summary.jsonl`
> (`reconnect_count`, `last_disconnect_reason`): on a `none_native` lane each one is a
> hole the replay verdict cannot see. The verdict itself is unchanged.

> **Data-arrival watchdog.** A feed can ack the subscription and then go
> *silent-but-connected* — keepalive/ping still flowing, but zero data frames (exactly
> how Coinbase's now-dead `level2_batch` channel presented: acked, then nothing). Left
> unguarded, `GenericWebsocketCollector.stream` blocks forever in `async for message in
> websocket`, so the segment never reaches its count, never writes a replay summary, and
> the lane silently stops producing without raising. A collector configured with
> `CollectorConfig.idle_timeout_seconds > 0` bounds the wait for each next data frame; if
> none arrives in time it **ends the segment cleanly** (the run finalizes — metrics +
> replay summary written — and the worker loop opens a fresh segment) rather than hanging
> in `recv`. Each fire increments `idle_timeout_count`, recorded in
> `metrics/summary.jsonl` and surfaced by `health` as a non-blocking
> `idle_timeout:<worker>` finding for active workers (it self-heals via the fresh
> segment, so it does not mark the worker blocking). **Default off** (`0.0`); enable
> per-lane via the ops config (`idle_timeout_seconds`). The two Binance spot depth
> lanes run their own socket loop and ignore it. Complementary to the Bybit keepalive
> above: keepalive keeps the connection from being dropped; the watchdog catches a
> connection that stays up but stops delivering.

---

### 4.4 OKX `books` depth — linked-chain `sequence` (provable)

OKX `books` carries `seqId` and `prevSeqId` on every update, where
`prevSeqId(N) == seqId(N-1)` — a **linked chain** rather than a dense counter (the
ids themselves are not contiguous). The normalizer maps `prevSeqId` →
`first_update_id` and `seqId` → `final_update_id`, and replay
(`replay_depth_stream_run(chain_sequence=True)`, `mode="stream_snapshot_chain"`)
validates the chain by **equality** instead of `delta == 1`: within an anchored
sub-book, a delta whose `first_update_id` does not match the previous event's
`final_update_id` is a provable gap, and a regressed `final_update_id` is a
reorder — both **block promotion**. A snapshot reseeds the baseline (its
`prevSeqId` is `-1`), so the id jump at a re-snapshot is never miscounted. The
summary is tagged `gap_detection="sequence"` — same provable class as Binance/Bybit
depth, different proof shape. OKX **trades** carry no provable sequence and are
`none_native` (§4.3). Both apply to spot and the linear perp (`BTC-USDT-SWAP` →
`okx_perp_*` lanes).

### 4.5 Binance USDT-M perp — REST polling lanes

The Binance futures *websocket* is jurisdiction-blocked from the maintainer's
deployment (acks SUBSCRIBE, streams zero frames), while `fapi` REST works — so the
perp lanes poll REST (`binance-futures-rest-worker`), one lane per stream:

- **`trades`** (`/fapi/v1/aggTrades` → `binance_perp_trades/`): the aggregate-trade
  id is a dense per-symbol counter, and the poll cursor (last seen id + 1) is
  **persisted across segments and restarts**, so the lane is **gap-proof end-to-end**
  — `gap_detection="sequence"`, same §4.2 bar. Its clock-skew gate is 6 h, not 60 s,
  because a restart catches up by id; the hourly scorer of unscored runs must use the
  same gate (`max_clock_skew_ms` on `score-binance-perp-trades`; it used 60 s until
  2026-12-25 and kept 48 complete catch-up runs out of curated).
- **`depth`** (`/fapi/v1/depth` → `binance_perp_depth/`): per-poll independent
  full-book snapshots, no diff stream — `none_native` (§4.3), each poll is its own
  anchor.
- **`funding`** (`/fapi/v1/premiumIndex` → `binance_perp_funding/`): mark price,
  index price, and funding rate — a low-rate metric (mark ticks ~1/s, funding every
  8 h), so REST polling loses no fidelity. Normalized into the **`funding` dataset**
  and promoted to `curated/research/funding`; scored by `replay_funding_run`
  (`none_native`: finite-positive marks, monotonic timestamps — there is no sequence
  to prove).
- **`open_interest`** (`/fapi/v1/openInterest` → `binance_perp_open_interest_<symbol>/`,
  one lane and one raw dir per symbol, 1 s configured poll as verified 2026-09-22 —
  never share a raw dir between
  lanes: run dirs are named to the second, so lockstep segments merge): venue-computed
  contract count, `price` None by
  contract (see "Open-interest channel" above), value in `size` +
  `metadata.open_interest`. Normalized into the **`open_interest` dataset** and
  promoted to `curated/research/open_interest` (v11); scored by
  `replay_funding_run` on `size`. Venue history is ~30 days, so this lane is the
  finer-than-five-minute record — the Vision daily zips (reference-data) cover 5-minute
  history losslessly but trail by a day.
  Configured polling is not guaranteed receipt or venue-value refresh cadence;
  see the dated bounded check in [docs/lanes.md](docs/lanes.md).

### 4.6 Text-capture lanes (`text-rss`, `text-reddit`) — the `text` dataset

Two REST-polled lane families capture public **natural-language text** (ROADMAP
item 15, owner-approved 2026-07-13). They are NOT market data: they have their own
dataset (`text`), raw root, curated target, and replay verdict, and none of the
market/trades/funding semantics above apply to them.

- **`text-rss`** — five fixed crypto news RSS/Atom feeds (CoinDesk, Cointelegraph,
  The Block, Decrypt, Bitcoin Magazine), polled every 1–5 minutes with
  **conditional GET** (`ETag` / `If-Modified-Since`), gzip tolerated. Validated by
  the 72 h P0 probe: 10,740 polls, 421 item rows (384 new / 37 edits), zero
  duplicate new ids, zero missing or future source timestamps, two transient
  network errors.
- **`text-reddit`** — a fixed subreddit list, polled read-only via a Reddit **OAuth
  client-credentials (app-only) token**: `/r/<sub>/new` (posts) + `/r/<sub>/comments`,
  paced ~1 s between requests (~10 QPM at the default 60 s sweep against the
  ~100 QPM app budget). **No account password is involved anywhere**; the app
  id/secret live in an external json outside the repo (`<ops_root>/reddit_app.json`).

**Capture contract.** Raw text only — no capture-time NLP, sentiment, or keyword
filtering beyond the fixed source list itself. Every clean row carries the
envelope: `source` (lane family: `rss`/`reddit`), `product` (feed key /
subreddit), `channel="text"`, `event_type` (`new`/`edit`), `source_id` (guid/link
or reddit fullname), `source_ts` (**platform-claimed** publish/create time),
`ingestion_ts` (**plant clock — the authoritative time axis**; mirrored as
`received_at` so the parquet `event_date` partition derives from ingestion, never
from the claim and never from promotion time), `content_hash`, `raw_item` (the
untouched raw payload: the XML item fragment / the reddit child JSON as a string),
and poll metadata (`metadata.poll`: poll_seq, http_status, latency_ms, feed
url/listing).

**Dedup & edits.** The dedup key is `(source, source_id, content_hash)`. The
`content_hash` is computed over the item's **semantic fields only** (RSS: title,
link, summary; reddit: title+selftext / comment body), so raw-only feed churn
(attribute noise, whitespace, tracking params outside those fields) emits **no
row**, while every semantic edit is retained as a new row with `event_type="edit"`
and the same `source_id` (the probe's 37 edits split 25 semantic vs 12 raw-only).
A content revert (A→B→A) legitimately re-emits an earlier key; the scorer reports
it (`duplicate_envelope_keys`, non-gating) and exact-once readers should keep the
latest `ingestion_ts` per key. The seen-map cursor is persisted OUTSIDE the run-dir
tree (`raw/text/_cursors/`) and advances only after a segment's clean events are
durably closed — **at-least-once**: a crash re-emits a bounded window as duplicate
rows (absorbed by the key at read time), never a gap.

**Layout.** Runs: `raw/text/<lane>/<YYYYMMDD_HHMMSS>/…` with the standard §2.1
run-dir shape (`text_rss`, `text_reddit`). Curated:
`curated/research/text/schema_version=v2/source=<rss|reddit>/instrument=<feed-or-subreddit>/event_date=<ingestion date>/`
— the same v2 partition key set as every other dataset (the `instrument` slot
carries the feed key / subreddit). Quarantine: `quarantine/text/<lane>/…`. No
hot-path normalized parquet by default (curated comes from the promote job; config
can opt in).

**`replayable` (verdict `replay_text_run`, `mode="text_poll"`,
`gap_detection="none_native"`)** iff **all** hold:

- `event_count > 0`
- every row carries the full dedup envelope (`source_id`, `content_hash`,
  parseable `ingestion_ts`) — findings `missing_envelope_fields`
- `ingestion_ts` is monotonic non-decreasing (it is the plant's own clock, so a
  violation is a real collector/clock defect) — finding `non_monotonic_ingestion_ts`

Reported, **non-gating** diagnostics: `duplicate_envelope_keys` (reverts),
`missing_source_ts` / `unparseable_source_ts`, and the source-clock honesty pair
`stale_source_ts` (ingestion lag > 1 h by default) / `future_source_ts` (claim
ahead of ingestion by > 5 min), plus `max_source_lag_seconds`. The probe's ~16 h
stale Cointelegraph publish timestamp is exactly why these never block: the claim
is preserved verbatim, the plant clock is authoritative.

**Empty segments are quarantined by design.** A quiet poll window legitimately
captures zero items; the segment still writes a `no_events` replay summary (even
when no clean events file exists), scores unreplayable, and is quarantined —
nothing is lost, and every text run ends **either promoted or quarantined**, so
the offload accounting never strands an unaccounted orphan (the funding-lane
lesson). The hourly `backfill-text-replay` catch-up job scores crash-orphaned runs
the same way (`require_events=False`) but never touches runs younger than its
`min_age_hours` floor (default 1 h, 2× the live segment length) — scoring a run
the collector is still writing would mint a premature verdict that the
quarantine/promote jobs act on permanently.

Text lanes are **not** part of the market research manifest (§6), which discovers
lanes from `raw/market` only; consumers read `curated/research/text` directly and
join as-of on `ingestion_ts`.

### 4.7 Hyperliquid frozen-wallet fills — REST-polled `trades`

The owner-approved `hyperliquid-wallet-flow` lane polls the official, keyless
Hyperliquid `POST /info` `userFillsByTime` endpoint for one externally stored,
frozen cohort. It is read-only: no API key, wallet signature, account endpoint,
order, or trading permission is used. The initial cohort is 10 public wallet
addresses and the target coins are BTC, ETH, and SOL.

Each fill reuses the v2 `trades` row contract. `source="hyperliquid"`,
`channel="trades"`, `event_type="user_fill"`, `exchange_time` is the venue fill
time, and `received_at` is the plant receipt time. Hyperliquid `B`/`A` maps to
aggressor `buy`/`sell`; instruments are `perp:hyperliquid:<COIN>USDC`. Metadata
preserves the public wallet, frozen candidate/cohort ranks, cohort hash and
prospective boundary together with direction, starting position, realized PnL,
taker/crossed status, fee/token, transaction hash, order/trade/client-order IDs,
and TWAP ID.

The source has no dense sequence proof, so replay uses
`replay_wallet_flow_run` (`mode="wallet_flow_none_native"`,
`gap_detection="none_native"`): `replayable` means structurally clean, not
complete. Structural ordering is **per wallet** — exchange timestamps must be
monotonic non-decreasing within each `metadata.wallet`, never across wallets,
because a run legitimately interleaves cohort wallets whose poll windows sit at
different depths (outage catch-up, per-wallet error recovery); a row with no
wallet metadata fails the run. The scorer's clock-skew gate defaults to the
lane's resume-window-sized capture gates (90 days). Dedup is the composite
`(wallet, trade_id)` key across overlap polls and all durable clean rows,
including unfinished prior runs. A cap-sized response is treated as a truncated
page: fills strictly older than the newest returned timestamp are consumed and
the per-wallet high-water advances to that boundary, so the next poll pages
forward (a cap-sized page whose fills all share one timestamp is an error);
the poll is marked incomplete either way. A failure for one wallet is isolated
but marks the poll incomplete.
Per-wallet attempts, successes, response counts, high-water timestamps, global
duplicates/errors, cohort hash, and prospective boundary are atomically persisted
in `_collector_state.json`.

Implementation correction (2026-09-14): capped-page continuation uses a separate
in-memory cursor at the inclusive boundary, without reapplying the ordinary
overlap. After an uncapped response, ordinary overlapping polling resumes.
The continuation cursor is never restored from the state file: prepared batches
may be only partly delivered when a segment ends, so restart still recovers
dedup/high-water from durable clean rows. No extra requests per sweep or faster
catch-up loop is introduced. Once a continuation ends, ordinary overlap re-entry
is clamped to the start of the page that ended it (in-memory `resume_floor`,
reported per wallet as `resume_floor_timestamp_ms`): the capped pages before it
were consumed whole, and re-entering them would re-cap and re-walk the same dense
region on every poll cycle. Late rows are still covered on the tail page and,
as before, over the full overlap once the high-water has moved past the burst.
A cap-sized tail page counts as capped, so a new fill that makes the tail page
exactly `response_cap` rows is delivered one poll later, never dropped.

Implementation correction (2026-12-19): the durable scan only sees hot runs, so a
wallet whose newest rows had all been offloaded to the cold tier restarted at
`prospective_start_at` and re-emitted every older fill (found in the 2026-12-18
audit: about half of curated wallet-flow rows are repeats). The poller now also
persists, per wallet, `durable_highwater_timestamp_ms` in `_collector_state.json`:
the newest `userFillsByTime` timestamp of a run whose `metrics/replay_summary.json`
says `replayable: true` (written after the run's files are closed and fsynced),
carried forward as the max of the restored value and the start-up scan, and
advanced once more at the end of a segment from that segment's own run when it is
replayable and `jsonl_fsync` is on (`durable_recorded_run` in the state file,
`durable_highwater_recorded` in `metrics/summary.jsonl`), so a lane outage longer
than the offload age cannot hide the last run. It is
never derived from prepared batches, unfinished runs or non-replayable runs. At
start-up the cursor is `max(hot high-water, durable high-water)` minus the usual
overlap; the hot dedup set is unchanged, so fills inside the overlap that only
live in cold runs may repeat (at-least-once), never anything older. A missing or
unreadable state file, a different `prospective_start_at`, or a value outside
[floor, now + 15 min] falls back to the previous behaviour, is logged, and is reported as
`durable_state_status`; per wallet, `startup_highwater_source`
(`hot_scan`/`durable_state`/`floor`) and `startup_highwater_timestamp_ms` record
the start-up decision. A wallet without a durable value (e.g. newly added) still
starts at the floor. Operational state only: row schema, partitions, raw types and
the replay verdict are unchanged.

Implementation correction (2026-12-21): the overlap repeat above was not rare. On
runs started after the 12-19 fix went live, 1,808 of 9,864 clean rows (18.3 %) were such
repeats, one wallet's dense burst alone 1,723, and they recur once per offload
cycle while the wallet is idle. The state file now also carries, at top level,
`durable_boundary_fills`: per wallet, the trade ids (with exchange ms) of the
`userFillsByTime` fills of finished replayable runs inside
[durable high-water - overlap, durable high-water], newest 20,000 kept. They come
from the same sources as the durable high-water (the start-up scan of replayable
hot runs, the restored file, and the segment's own run at its end, which now also
records a late fill that did not move the high-water) and are added to the dedup
set at start-up. A fill not in that set (a late fill inside the overlap) is still
emitted once. Entries for a wallet without a restored durable value, a stamp later
than it, or a malformed id are dropped; an old-format file without the field
behaves as before (status `missing`); the result is `durable_boundary_status` in
the state file and `durable_boundary_fill_count` per wallet. Ids of a wallet that
is no longer in the cohort are ignored without marking the file invalid. If a
window holds more fills than the cap, the oldest are not shielded and the wallet
shows `durable_boundary_truncated: true`. A segment whose run changed only the
boundary is named in `durable_boundary_recorded_run`; `durable_recorded_run` and
`durable_highwater_recorded` keep meaning that the high-water itself advanced. The
ids stay out of `metrics/wallet_poll_history.jsonl`. Operational state only, as above.

Per-run operational diagnostics at `metrics/wallet_poll_history.jsonl` retain
each sweep's request bounds, response/cap/error status and cohort identity.
`diagnostic_version=1`, `delivery_status="prepared_not_acknowledged"` and
`historical_capture_complete=null` distinguish a fetched batch from rows durably
written or complete historical coverage. Final metrics include capped-response
and incomplete-poll counts plus the last poll status. These are additive
operational diagnostics; the event schema, partitions and replay verdict are
unchanged. An uncapped response does not prove historical completeness: the
official endpoint documents a window of the most recent 10,000 fills, so earlier
gaps may not be recoverable (observed 2026-09-14: a 62k-fill window was served in
full - treat the limit as a risk, not a guarantee either way; completeness is
measured against the node archive, see Backfill provenance below). A page-sized
single-timestamp group remains an
explicit error rather than being skipped. The history file is written through
the metrics `JsonlSink` (per-line fsync, like `summary.jsonl`); a failed append
never aborts the poll - it is counted in `_collector_state.json`
(`poll_history_error_count`, `last_poll_history_error`) and the prepared rows
are still returned to the pipeline.

Backfill provenance (owner decision 2026-09-14). A gap the poller can no longer
reach may be recovered from the owner-held mirror of the chain's
`node_fills_by_block` stream with `backfill-wallet-flow-from-node`. The tool writes
an ordinary lane run (raw + clean + metrics) under the lane's raw root so the one
sanctioned promoter lands it; rows are produced by the lane's own normalizer and
carry the same metadata keys. Two fields differ from a polled row and are the
contract for telling them apart: `raw_type="node_fills_by_block"` (polled rows say
`userFillsByTime`) and `received_at` = the moment of the backfill, because the plant
did not hold the row before then - under the availability join above a backfilled
fill is late data, which is the truth. `exchange_time` and the per-wallet ordering
gate are unchanged. Dedup is the same `(wallet, trade_id)` key against every durable
clean row, so a backfill never duplicates a fill the poller recovered, and re-running
it is a no-op. Backfilled rows are admissible for completeness-oriented work
(positions, PnL, flow totals) and MUST be excluded from any evaluation that relies
on receipt-time availability. The run's `metrics/summary.jsonl` row records
`capture_source`, the source window and the dedup counts.

TWAP slice fills (2026-10-06). `userFillsByTime` never returns a wallet's TWAP
slice fills (zero transaction hash); only `userTwapSliceFills` does, and that
endpoint has no time window - it serves the most recent 2,000 slices. Every
`twap_every_polls` polls (default 5, `0` disables) the poller also reads that
endpoint per wallet, applies the same target-coin filter and `(wallet, trade_id)`
dedup, and emits new slices with `raw_type="userTwapSliceFills"` and `twap_id`
lifted from the response wrapper. The rest of the row contract is unchanged. Since
v18 the replay ordering gate is per (wallet, endpoint stream): TWAP slices are
monotonic among themselves per wallet, and may follow a newer `userFillsByTime`
fill of the same wallet. TWAP rows never move the `userFillsByTime` high-water,
including on restart (the durable scan keeps them for dedup only). Because the
endpoint can re-serve slices whose rows were already offloaded to cold storage,
which the start-up dedup scan does not read, a slice older than the oldest hot
run's creation time plus 6 h is never emitted (`twap_beyond_horizon_count`); with
no hot run the horizon is the poller's start. A newly visible slice older than a
slice the current run already emitted for that wallet is deferred to the next run
(`last_twap_status="deferred_to_next_run"`). A 2,000-row TWAP response whose
oldest slice is at or after the newest slice seen before (all coins; this run, or
the previous run's `_collector_state.json`, which is diagnostic-only and safe to
restore) may have lost slices (`window_gap`). A failed read and a non-empty
response with no readable slice (`unparseable_response`) also count. All of these
keep the poll incomplete until a clean TWAP read. TWAP counters (requests, errors,
emitted, duplicates, distinct deferred, gaps, beyond-horizon) are in
`_collector_state.json` and the segment summary, separate from the
`userFillsByTime` counters. Two operating rules follow. The node backfill
(`--apply`) must run with the lane stopped, because a running poller does not see
rows written after its start and its TWAP read is not limited to the high-water
window. And the runner's in-process scorer keeps the pre-v18 per-wallet gate until
the next guarded runner restart: until then a crashed segment holding TWAP rows
that follow newer fills can be quarantined by it, and its rows are re-fetched by the
next run while they remain in the endpoint windows. Before this, every TWAP-executed
target fill was missing from the lane: the 2026-09-14 and 2026-09-15..19 "silent
per-wallet stalls" were exactly that. The node archive that measured those gaps
stopped on 2026-09-26 (AWS account closed), so slices that leave the 2,000-row
window are now unrecoverable.

Consumers performing the registered causal evaluation MUST filter on the frozen
cohort's `prospective_start_at` and join using event time plus an explicit
receipt/availability delay. Rows from earlier scratch or snapshot work are
diagnostic only and are not admissible future evidence.

### 4.8 Hyperliquid leaderboard snapshots — raw-only reference lane

The `hyperliquid-leaderboard-snapshot` job (owner-approved 2026-08-17) archives
one point-in-time copy per day of the public, keyless Hyperliquid leaderboard
(`stats-data.hyperliquid.xyz/Mainnet/leaderboard`: ~42k wallets with
day/week/month/all-time PnL, ROI, volume, and account value). Purpose: the
venue exposes only the CURRENT leaderboard — historical states cannot be
reconstructed retroactively — so these snapshots are the only source of honest
**point-in-time cohort selection** for adaptive wallet-cohort rules (ROADMAP:
adaptive wallet-cohort program). Every uncaptured day is unrecoverable.

This is a **raw-only reference lane**, a lighter contract than market lanes:

- Layout: `raw/market/hyperliquid_leaderboard/<run_id>/raw/leaderboard.json.gz`
  (the exact upstream bytes, gzipped, sha256 recorded) +
  `metrics/summary.json` (`fetched_at`, `raw_bytes`, `sha256`, `row_count`,
  `parse_ok`). One run directory per snapshot.
- No clean/quarantine split, no normalization, no replay verdict, no
  promotion: the archived snapshot itself is the deliverable, and it is parsed
  at read time only. A malformed or empty payload still archives the raw bytes
  but FAILS the job, so runner job-status counters surface it.
- Retention: keep indefinitely (a few MB/day gzipped). Excluded from the
  offload accounting gate (there is no promotion/quarantine index to prove);
  reference lanes surface in offload reports as `unconfigured_lane` by design.
- Selection rules computed from these snapshots are versioned research inputs;
  a cohort chosen with information from snapshot date T is prospective only
  for fills with event time > T (same admissibility logic as §4.7).

### 4.9 Options-IV snapshots (Binance eapi + Deribit) — raw-only reference lanes

The `binance-options-chain-snapshot` and `deribit-options-snapshot` jobs
(scope reassignment from `G:\Binance_IV_V1` proposed 2026-08-29; the owner's
merge of the PR that added this section is the approval — cutover steps queue
in ROADMAP's Decision queue) archive point-in-time options-market state on
the cadences the V1 series has actually run since 2026-05 (its first weeks
were ~2-min; cadence is the job's `interval_seconds`, so raising resolution
is a config decision, not a code change): every 15 min the full Binance
options chain (`eapi.binance.com`: exchangeInfo + mark + ticker for all
contracts, plus per-underlying index, BTC + ETH), and every 5 min Deribit's
live option instrument list plus option and future book summaries per
currency (BTC + ETH). Purpose: both venues expose only CURRENT chain state —
quotes, IVs, and greeks at a past instant cannot be reconstructed
retroactively — so every uncaptured interval is unrecoverable (the V1
collector's 2026-08-11..27 Deribit outage is permanent).

Same raw-only contract as §4.8, multi-payload:

- Layout: `raw/market/binance_options_chain/<run_id>/raw/<endpoint>.json.gz`
  and `raw/market/deribit_options/<run_id>/raw/<endpoint>_<CCY>.json.gz` (the
  exact upstream bytes per endpoint, gzipped, sha256 recorded per payload) +
  `metrics/summary.json` (per-payload `url`, `fetched_at`, `raw_bytes`,
  `sha256`, `row_count`, `parse_ok`, `error`, plus overall `parse_ok` and
  `failures`). One run directory per snapshot. The shared skeleton is
  `collectors/raw_snapshot.py`; both lanes (and any future 4.x raw-only lane)
  must go through it so the on-disk contract cannot drift per lane.
- `summary.json` is ALWAYS written, including when a payload's fetch fails
  outright (the failure is recorded per payload and the job then fails). A run
  directory WITHOUT `metrics/summary.json` therefore means the process was
  killed mid-run — it is not a settled snapshot and read-time consumers must
  skip it.
- No clean/quarantine split, no normalization, no replay verdict, no
  promotion: snapshots are parsed at read time only. A malformed payload, an
  empty chain/result, a Deribit JSON-RPC error body (Deribit signals throttling
  this way, sometimes over HTTP 200), or a Binance ticker with no contracts for
  a requested underlying still archives whatever raw bytes arrived but FAILS
  the job, so runner job-status counters surface it. The next scheduled
  interval is the retry — per-request retry budgets are deliberately tight
  (3 attempts, 20 s timeout, backoff capped at 15 s) so a venue brownout fails
  the job cleanly instead of outliving the runner's subprocess timeout.
- Binance fetches inherit the fapi REST rule: bounded 429 retry honoring
  `Retry-After`, and NEVER retry 418 (the hammering-escalation ban signal).
- Retention: offloaded to the cold tier `age_only` (there is no promotion or
  quarantine index to prove), declared in the `archive-offload-cold` lane list
  so they do not surface as `unconfigured_lane`, AND pinned in the cleanup
  job's `raw_policy` (`market/<lane>=3650`) so the hot-tier `raw_days` default
  deleter can never touch unrecoverable snapshots if the offload rows are ever
  missing from a config.
- Freshness: both job types are in `POLL_LANE_JOB_TYPES`, so the health
  report's `poll_lanes` table carries their staleness — that table is what the
  cutover runbook's parallel-run check reads.
- Pre-cutover history (Binance chain CSVs from 2026-03-26, Deribit from
  2026-05-17) stays frozen in `G:\Binance_IV_V1\data\` — it is V1-schema CSV,
  not this contract, and is deliberately NOT imported into the archive (same
  policy as the Vision open-interest backfill kept in reference-data).

---

### 4.10 `liquidations` channel - receipt-ordered verdict (v12)

Scorer: `replay_liquidations_run` (`mode = "liquidation_stream_none_native"`,
`gap_detection = "none_native"`, `replay_type = "trades"` so the run-dir
contract and the tooling that reads `metrics/replay_summary.json` are
unchanged). It replaces the trades-stream verdict (4.3) on every lane that
emits `channel = "liquidations"` (Bybit `allLiquidation` per symbol, OKX
`liquidation-orders` all swaps, Binance `!forceOrder@arr` when collectable).
Re-score history with `backfill-trades-replay --liquidations --overwrite
--max-age-hours <hours>` (the default 24 h window silently skips older runs).

Why not 4.3: a liquidations channel is not a trade tape. The all-venue OKX
subscription interleaves hundreds of products (global exchange-time order is
meaningless - the per-wallet v9 and per-product OI v11 lesson again), and OKX
publishes liquidation details late and in batches, so exchange->receipt skew
measures the venue, not the collector. Under 4.3 every OKX day-run failed
with `non_monotonic_event_time` + `excessive_clock_skew` while the capture was
complete.

`replayable` iff **all** hold (these are the capture's own guarantees):

- `event_count > 0`
- every row has `channel == "liquidations"` (finding `wrong_channel`; the
  Bybit `allLiquidation`/`publicTrade` shape collision must fail closed)
- `price` and `size` finite and positive (`invalid_prices`, `invalid_sizes`)
- `received_at` present on every row (`missing_received_at`) and monotonic
  non-decreasing across the run beyond a 1 s tolerance
  (`non_monotonic_received_at`; `RECEIVED_AT_STEP_TOLERANCE_MS`) - the
  collector's clock is the ordering the plant guarantees for this channel,
  absent host clock steps larger than that. Sub-second backward steps are
  recorded as `received_at_jitter` (below); a seconds-scale one means two
  writers on one run dir or a capture defect and fails closed

Recorded, **never gating**, in `informational_findings` (kept out of
`findings` so quarantine, promote and the lanes view read the verdict as
before):

- `delayed_delivery`: rows with |`received_at` - `exchange_time`| above the
  lane's `max_clock_skew_ms` (default 60 s). `delayed_delivery_count`,
  `max_delivery_delay_ms` (mirrored into `max_clock_skew_ms`). **This is a
  censored statistic:** the live quality gate (section 5, `max_delay_ms`,
  default 900 s; 3600 s on the OKX lane since v13) quarantines later rows as `stale_or_clock_skew` before they
  reach `clean/`, so the observed maximum is the gate ceiling, not the
  venue's tail, and a threshold at or above `max_delay_ms` makes the count
  identically zero. Keep the informational threshold well below the gate.
- `per_product_reorder`: `exchange_time` stepping backward within one
  product; count in `non_monotonic_count`.
- `received_at_jitter`: backward `received_at` steps within the 1 s
  tolerance; count in `received_at_jitter_count`.

`excessive_clock_skew_count` is 0 by construction on this mode. `product` /
`instrument_id` are set only when the run holds a single product (Bybit
per-symbol lanes); all-venue runs report `product = null` and `product_count`.
No liquidation id exists on any venue, so completeness is NOT proven -
consumers treat the data as best-effort (4.3 policy) and use `received_at`
as the availability clock. Liquidation lanes are raw-only (no promoter, offload
by age per section 7), so this verdict labels runs; it does not curate them.

---

### 4.11 Hyperliquid universe positions — raw-only reference lane (ingest)

The `hyperliquid-universe-positions-snapshot` job (owner-approved 2026-09-19 as
tier 5 of the completeness list) archives, verbatim, every hourly positioning
sweep of the Hyperliquid wallet universe produced by the preregistered
`hl-liquidation-ladder-2026` study: ~22k wallets holding an open BTC/ETH/SOL
perp position (universe = the node census `wallet_coin_fpos`, notional ≥ $1k),
polled via `clearinghouseState`, one row per wallet × coin with signed size,
entry price, liquidation price, position value, leverage type/value, margin
used, account value and the poll timestamp, plus the venue mark/oracle/OI the
sweep recorded at its start (`marks.jsonl`, not archived here). Purpose: the
venue exposes only CURRENT positioning — the ladder of where forced sellers sit
at a past hour cannot be reconstructed — so every unstored hour is gone.

**This lane ingests; it never polls the venue.** The sweep already spends 720
of the 1200 weight/min per-IP budget for ~55 min of every hour (0 HTTP 429 over
97 sweeps as of 2026-09-19); a second poller from this host would starve a
preregistered study to duplicate its own readings. Consequences a reader must
hold:

- **Provenance is the study's derivation, not venue bytes.** The archived
  file is the sweep's Parquet (`user, coin, szi, entry_px, liq_px,
  position_value, lev_type, lev_value, margin_used, account_value, poll_ts`),
  produced by the study's `parse_state`; positions in coins other than
  BTC/ETH/SOL and the rest of the `clearinghouseState` payload are not kept.
  Capturing the raw payload would need an amendment to the study's collector
  (a raw tee, ~250 MB/day gzipped) — an owner decision, not made.
- **Coverage is the sweep's coverage**: ~19-20k of ~22k wallets per hour
  (tier A, near-liquidation wallets, every sweep; tier B as the time budget
  allows), i.e. 83-95 % of venue OI in BTC/ETH/SOL. A wallet's row carries its
  own `poll_ts`; treat readings older than the sweep hour as stale per the
  study's rule (8 h).
- **Completion signal is the sweep manifest**
  (`log/snapshot_manifest.jsonl`, sha256 per finished file). A sweep is
  archived only once listed there and hashing to the listed value; an unlisted
  file is left for the next run, a listed file with a different hash is
  reported and NOT archived, and the job fails so the runner counters show it.
- **Series lifetime is the study's.** The sweep runs until the ladder study's
  single read (2027-03-31); continuing the series past that is a separate
  decision (own poller or a study extension).

Layout, same raw-only contract as §4.8:
`raw/market/hyperliquid_universe_positions/<run_id>/raw/sweep=YYYYMMDDTHHMMZ.parquet`
(byte-identical copy, verified by sha256 before and after copy) +
`metrics/summary.json` (`sweep_id`, `sweep_started_at`, `sweep_ended_at`,
`source_path`, `manifest_path`, `ingested_at`, `raw_bytes`, `sha256`,
`manifest_sha256_match`, `row_count`, `manifest_rows`). `run_id` is the sweep
timestamp (`sweep=20260919T1702Z` → `20260919_170200`). "Archived" is
defined by the lane's own ledger `<lane>/_ingested.jsonl` (run_id, sha256,
ingested_at per archived sweep; the leading underscore keeps it out of
offload's run enumeration), NOT by hot-tier presence: offload removes hot run
directories after a few days while the source never rotates, so keying on
the run directory would re-ingest every offloaded sweep hourly. A ledgered
sweep is skipped; a ledgered sweep whose manifest hash later differs is a
failure, never a rewrite; nothing is rewritten or deleted. The job FAILS (after archiving what is available) when
the newest finished sweep is older than `stale_after_seconds` (default 3 h;
a finished sweep appears ~1 h after its nominal hour, so this fires after two
missed hours) — the freshness row lives in the health report's `poll_lanes`.
No clean/quarantine split, no replay verdict, no promotion. Retention: keep
indefinitely (~1.5 MB per sweep, ~35 MB/day); offloaded `age_only` to the
cold tier like §4.9, and therefore mirrored. The source directory itself is
separately preserved to the pair drives by the study's `hl-ladder-preserve`
task; this lane adds the plant's contract, freshness monitoring and
offload/mirror path, not a third copy of the bytes on the same disk.

## 5. Live quality gate (pre-replay)

Applied per event during collection; failures go to `quarantine/events.jsonl`
with a `reasons` list and are excluded from the normalized/clean stream:

`parse_errors` (any), `invalid_side`, `non_positive_price` / `negative_size`
(non-trades channels), `stale_or_clock_skew` (delay `> max_delay_ms` or
`< -max_future_skew_ms`), `non_monotonic_sequence` (strictly decreasing
`sequence`), `unknown_event_type`,
`invalid_trade_price` / `invalid_trade_size` (trades-channel events whose price or
size is missing or not finite-positive — mirrors the §4.2 promotion bar, so one odd
print quarantines alone instead of failing its whole segment at scoring; these
subsume the generic price/size checks on the trades channel so a bad print yields
exactly one reason),
`subscribe_replay` (prints a venue re-delivers at subscribe time — Kraken's
trade-channel `snapshot` frame, Coinbase's `last_match`. Promotion has no
cross-run row dedup, so a replayed print re-entering clean would duplicate in
curated. A tagged print passes ONLY when the run's sequence cursor proves it new
— i.e. it covers a mid-run reconnect window; everything else, including all
segment-start replays, is quarantined. Replayed prints always remain in raw and
in quarantine. Health excludes this reason from the high-quarantine-ratio alarm).

The gate is a fast online filter; §4 replay is the authoritative, whole-run
verdict that gates promotion. (The text lanes run their own envelope-integrity
gate instead — `missing_source_id` / `missing_content_hash` / `missing_raw_item` /
`unknown_event_type`, and deliberately **no** staleness reason — see §4.6.)

---

## 6. Consuming the data

1. **Read curated, not raw.** Pull from
   `curated/research/{market_replayable,trades_replayable,funding}/schema_version=v2/source=<src>/instrument=<canonical>/event_date=<date>/`.
   Everything there passed §4. (Legacy pre-cutover data sits under
   `schema_version=v1` with venue-only partitions.)
2. **Check the manifest first.** `research_manifest_latest.json` is tagged with
   `standards_version` (matches `STANDARDS_VERSION` above) and carries two views:
   - `lanes` — the canonical per-`(venue, instrument, dataset)` readiness. Each
     lane is discovered from its raw lane directory
     (`<venue>[_perp]_<dataset>[_<instrument>]`; perp lanes report venue
     `<venue>_perp`, covering `depth`/`trades`/`funding`), carries a
     `gap_detection` tag (`sequence`/`checksum` = provable; `none_native` = §4.3
     best-effort; `unknown` = no replay summary observed yet — never assume
     provable; a lane's tag is the worst class it has ever produced), and lists
     per-`event_date` `readiness`. Readiness is driven by the curated promotion index
     (`run_path` → lane, accurate per instrument) and the lane's raw replay
     summaries — **not** the Parquet partitions (which, since v2, do carry an
     `instrument` partition; see §2).
   - `days` — the legacy single global day timeline (Binance depth) kept for
     back-compat; prefer `lanes`.

   `readiness` values (same rule in both views):
   - `ready` — promoted rows present, no bad raw runs that day
   - `ready_with_quarantine` — promoted rows present, but some raw runs were
     unreplayable / missing summaries
   - `building` — the current UTC day, still collecting
   - `missing` — nothing promoted
3. **Pin `schema_version`** in your reader so a future bump doesn't silently
   change columns under you. Pin `standards_version` from the manifest too if you
   key off its shape.

> **Note (v2):** curated/normalized Parquet now carries an `instrument=` partition
> (the sanitized canonical symbol), so per-instrument lanes of the same venue no
> longer share partitions — pull by `(venue, instrument, event_date)` straight off
> the path. The manifest's readiness still comes from the promotion index + raw
> replay summaries (authoritative per originating lane), not from globbing the
> Parquet layout. Legacy v1 partitions (venue-only) coexist for pre-cutover data.

---

## 7. Retention

- **Raw** (`raw/market/<src>`, `raw/text/<src>`): default **14 days**, overridable
  per dataset via the cleanup job's `raw_policy` (`market/<src>=<days>`,
  `text/<src>=<days>`). Raw is the rebuild source; keep it long enough to
  re-promote after a logic fix. Text lanes offload through their own
  `archive-offload` job (own `raw_root`) with the same indexed gate.
- **Raw cold tier**: aged raw runs are **verify-moved** (not deleted) to
  `D:\market_archive_cold` by the `archive-offload` ops job. The job-level
  offload age defaults to 14 days and may be overridden per lane; the live
  Kalshi quote lane uses 3 days because its curation is inline. Indexed lanes
  move only after a run appears in the lane's promotion index (the curated copy
  is durably on disk) or quarantine index (known-bad or an aged processing
  timeout with a bounded diagnostics bundle). Runs in neither index are never
  moved. When the optional preserve-first unaccounted backstop is enabled, a
  run still outside both indexes after at least the full offload-age window is
  classified `aged_unaccounted`, receives diagnostics, and enters the
  quarantine index; only then can the normal byte-verified cold move proceed.
  `age_only` lanes may move once old enough when curation is inline or the source
  is retired. Every move is
  recorded in `_offload_index.jsonl`, so raw remains a locatable rebuild source
  after offload.
- **Curated / quarantine / manifests**: retained indefinitely (no auto-prune
  today). Curated is the long-lived research artifact.
- **Normalized** (2.2, retired v13): no new writes; the historical tree is on the
  cold tier (`D:\market_archive_cold\normalized\`, moved 2026-09-10/11) and kept
  there, not deleted.
- Cleanup runs in **dry-run by default** (`--apply` to act).

---

## 8. Roadmap (NOT guaranteed yet)

The forward-looking plan lives in [`ROADMAP.md`](ROADMAP.md). Items there are
aspirations, listed so nobody mistakes them for the current contract — notably:

- **Per-pair precision table for Kraken `depth` checksum validation.** Checksum
  validation is live for BTC/USD (`_KRAKEN_BOOK_PRECISION`); other Kraken pairs
  fall back to `none_native` until their `(price, qty)` precision is added.
- **MEXC depth upgrade to provable `sequence`** if the captured `version` proves
  dense against live frames (the Bybit-depth path).
- Continuous day-bounded rotation as the default run model (vs. wall-clock
  segment rotation).


## 4.12 Optional Bybit session evidence (sidecar version 1)

Implemented for the existing Bybit `linear` `BTCUSDT` `orderbook.50` depth lane
only. `--session-evidence` / per-job `session_evidence: true` enables it; default
false. The option passes through central ops and segmented-worker dispatch. No
example/live config enables it, no socket or scheduler lane is added, and the
public endpoint remains `wss://stream.bybit.com/v5/public/linear`.

`session_evidence/events.jsonl` contains sequenced connection/open/end/boundary,
subscription request, received-frame hash/size and UTC/monotonic clocks, decoded
payload hash, acknowledgement payload, snapshot reset, decode failure, raw-write
binding and terminal records. A raw-write binding names the global one-based
ordinal, connection and receive sequence plus the canonical decoded-envelope
SHA256. The terminal manifest lists raw shards in chronological order with row
counts, byte sizes and SHA256, resolving each ordinal to its final shard/row.
Wire-frame hashes identify receipts but cannot be reconstructed from reserialized
legacy raw; this sidecar does not claim to preserve wire-exact payloads.

The journal has a 64 MiB total byte ceiling and 1 MiB queued-byte ceiling. One
process-wide daemon writer slot keeps a stuck disk from accumulating a writer per
segment. Producers enqueue without waiting for disk; the writer flushes each line
and batches fsync (64 records or 200 ms at the next write). Any journal failure,
byte/queue exhaustion or missing receipt disables evidence, without stopping the
existing raw/clean collector. No unbounded retries or provider calls are added.

The enabled path explicitly closes the async stream and market sinks. Only then
can the writer prepare `manifest.json`: file hashes, counts, termination reason,
`capture_complete`, `session_admitted`, issues, and `economic_admission: false`.
Hashing and manifest I/O run on that writer, not the collector's event-loop thread.
The collector waits at most two seconds. Failed/timed-out preparation leaves no
admissible manifest (a tmp file is not a manifest); the writer checks its deadline
again after fsync and before publication. An atomic rename already started before
that deadline can complete later if the OS stalls: the wait bound is not a hard
publication-time bound. Such a late manifest still covers closed, hashed files,
not an incomplete capture. Missing or torn evidence refuses.
Legacy metrics `partial=false` alone NEVER establishes this completion state.

`verify_session_evidence(run_path)` is an offline consumer for an explicitly named
finalized run. It verifies the exact raw-file set, journal/raw byte hashes, positive
counts, connection/run/process identities, requested topic, received/decoded/ack
and snapshot bindings, UTC/monotonic consistency (0.5 s tolerance), and one-to-one
persisted book-frame bindings. Altered hashes or internally inconsistent evidence
refuse. These unsigned records prove internal integrity, not authenticity against
wholesale replacement by someone with archive write access.

Connection boundaries invalidate frame eligibility until a fresh snapshot.
This first version conservatively refuses the WHOLE RUN when it contains a
boundary, decode failure, unanchored row, unpersisted pre-ack frame or clock jump;
it does not select a favorable subinterval. A new snapshot resets the anchor.
Observed update-id density does not establish a venue publication guarantee.
Existing replay scoring remains unchanged and is not substituted for this gate.

Sidecars live inside the source run and are included by the existing recursive
offload file manifest (which checks paths/sizes, not these content hashes). Readers
must still verify the sidecar's own hashes after offload. Rules/funding references and
ticker multiplexing are the optional v2 extension below; session
admission alone licenses no paper-return experiment or live trade.


## 4.13 Optional Bybit public reference evidence (sidecar version 2)

`--reference-evidence` / per-job `reference_evidence: true` is disabled by default
and requires `session_evidence: true` on the existing BTCUSDT linear depth-50
collector. Central ops/segment dispatch carries both options. No example or live
configuration enables them. Scope and prerequisites are checked before creating
run files. Version 1 journals remain readable.

The existing socket requests `[orderbook.50.BTCUSDT, tickers.BTCUSDT]` in ONE
subscription with a process-session request ID. A successful acknowledgement
must echo that ID. Each ticker payload and its UTC/monotonic receipt is journaled
and bound to the decoded-frame hash; tickers never enter raw/clean depth output
or its counters. Snapshots reset ticker state; deltas carry omitted fields from
the preceding snapshot. Wrong symbols, missing anchors or unbound receipts refuse
reference validation. Only depth frames reset the enabled path's idle deadline;
ticker/pong traffic cannot hide a stalled depth stream. A nonpositive configured
idle timeout resolves to 30 seconds on this optional path only.

One daemon lifecycle starts a bounded public rules GET concurrently with market
collection. When the market stream and sinks close normally, the collector returns
from the pipeline: the lifecycle performs the post-rules GET, then funding-history GET,
then enqueues all HTTP evidence and finalizes the journal. It never waits for HTTP
on the book-writing event loop. A crash before finalization is incomplete, even
if some HTTP requests succeeded. The existing process-wide journal-writer slot
remains occupied through this work; a segment starting before it is released
collects books but refuses its optional evidence. Thus this is not a guarantee of
reference coverage in every adjacent segment.

The segmented worker drains outstanding reference finalizers only at its terminal
exit, with a 33-second shared wait ceiling and cancellation of the exact owned
HTTP child on expiry. It does not drain between segments. A single-segment worker
can therefore add up to that bound before the next ops job starts; activation must
account for this source-coverage gap. Direct library users of `CollectorPipeline`
with references must call `drain_reference_finalizers()` before process exit.
The HTTP helper also has its own ten-second exit watchdog so a killed parent does
not leave an indefinitely trickling child. These time limits do not bound a kernel
operation that Windows itself cannot complete.

Public GETs are fixed to `https://api.bybit.com`, category `linear`, symbol
`BTCUSDT`: `/v5/market/instruments-info` before/after and
`/v5/market/funding/history?category=linear&symbol=BTCUSDT&startTime=...&endTime=...&limit=200`.
No keys, signed endpoints, inherited HTTP proxies, redirects or retries. Each
owned helper subprocess has a 10-second wall timeout (including DNS/TLS/body), an
8-second socket timeout and a 1 MiB response-body cap. Maximum three attempts per
normal segment, sequential, with a capture lifetime of 1,860 seconds. Timeout
terminates only that owned helper; capture expiry disables evidence, not books.
Bodies are preserved as base64 plus SHA256, HTTP status, fixed URL and UTC/monotonic
request/receipt clocks. The producer holds at most three capped responses until
market closure, keeping journal sequencing single-producer. The existing 64 MiB
total / 1 MiB queue limits also apply; base64 expansion or busy depth traffic may
exhaust them and refuse evidence. Caps are not a capacity guarantee for 30 minutes.

`verify_bybit_references(run_path)` first validates session/raw integrity, then
checks all three reference attempts, byte hashes, fixed endpoints, bounded and
journal-consistent clocks, unchanged contract-rule projections, ticker snapshot/
delta continuity and settlement-history coverage. It uses finite Decimal rule
values, bounded integral funding intervals and bounded ASCII timestamps before
integer conversion, requires Trading / LinearPerpetual / USDT and BTCUSDT, and rejects full
200-row funding pages, duplicate times, unexpected symbols and missing expected
settlements. No historical rules are applied to earlier book receipts.

The eligible interval starts only after the initial rules receipt, ticker anchor
and first persisted book; it ends at the last persisted book. Ticker coverage must
have no observed gap exceeding five seconds, including the last ticker to book
end. Empty funding history supports a no-settlement interval only when every
observed next-funding time lies more than five seconds after that end. This is
conditional on the observed venue schedule; it is not an exchange guarantee.
If any settlement is crossed, the settled rate is retained but
`funding_cashflow_complete` stays false: the public funding history has no exact
settlement mark, and nearby tickers/OHLC are not substituted. Unchanged before/after
rules are an interval assumption, not proof against unobserved temporary changes.

Reference integrity is distinct from `session_admitted` and always returns
`economic_admission: false`. Account-specific fees, fills, research admission,
sealed holdout and prior attempt budgets remain separate. No paper round-trip
or live trade is invoked. Official protocol references:
[WS connect](https://bybit-exchange.github.io/docs/v5/ws/connect),
[ticker](https://bybit-exchange.github.io/docs/v5/websocket/public/ticker),
[instruments](https://bybit-exchange.github.io/docs/v5/market/instrument),
[funding history](https://bybit-exchange.github.io/docs/v5/market/history-fund-rate).


## 4.14 Optional journal byte budget and disk headroom

For the scoped Bybit BTC linear depth journal, `--session-evidence-max-mib` /
`session_evidence_max_mib` selects an integer cap in 1..512 MiB; default **64**.
`--session-evidence-min-free-gib` / `session_evidence_min_free_gib` selects an
integer free-space floor in 100..4096 GiB; default **100**. Booleans, fractions,
numeric strings in ops JSON, and out-of-range settings are invalid. CLI text is
converted by argparse. Enabled-path validation occurs before creating run files.
Both settings pass through central ops and segmented-worker dispatch. Disabled
session evidence does not instantiate a writer or query free space.

The existing daemon journal writer queries available space on the run directory's
filesystem before opening the journal, before writing a record that crosses a
1 MiB check interval, and again after journal close before manifest preparation.
A query failure refuses evidence with `disk_headroom_unavailable`; insufficient
space refuses with `insufficient_disk_headroom`. The test at each checkpoint is:

`available bytes >= configured floor + max(0, total cap - journal bytes written)`.

A 512 MiB cap and 100 GiB floor thus require at least 100.5 GiB available initially.
This is a sampled free-space check, **not a reservation**, allocation, retention
policy, forecast, or guarantee against concurrent filesystem writers. Checkpoints
may permit up to about 1 MiB of journal writes between observations. Raw/clean and
other processes can consume space meanwhile; manifest metadata also needs space.
No free-space guard can make an already-full disk safe for the underlying market
collector. The optional guard simply avoids continuing journal writes once its
own next check fails; legacy market collection remains independent.

Disk queries stay on the writer, outside the market loop. A stuck query consumes
the existing one-writer slot; producer queue/total caps and the two-second terminal
wait still refuse evidence. It cannot create a disk-query thread per frame or
per segment. The optional Bybit HTTP lifecycle keeps its existing bounds.

Published v1/v2 manifests add `resource_budget`: total and queue byte caps,
free-space floor, check interval, successful probe count, and initial/last observed
free bytes. The offline verifier validates the recorded total-cap/floor ranges
and that hashed journal bytes fit that cap. Probe values are diagnostics, not
independent proof of historical disk availability. Earlier manifests without this
additive field retain the prior verification contract. Resource checks do not
change raw/clean schemas, replay verdicts or economic admission.

The **512 MiB setting is an offline-tested candidate**, not the new default and
not enabled in any live/example configuration. The September 25 projections fit
this cap with 20% headroom, but throughput, observed payloads, retention and source
continuity still require separate checks. Worst cap consumption is 24 GiB/day at
48 full segments; this change does not reserve or authorize that ongoing budget.
The 1 MiB queue, oversized-HTTP refusal, writer-slot handoff and terminal-job gaps
remain unchanged. Do not treat a successful disk probe as permission to activate.


## 4.15 Hyperliquid public trade tape with wallet pair — WS `trades` (2026-10-06)

Owner-approved 2026-10-06. Three lanes (`hyperliquid-{btc,eth,sol}-trades`, job type
`hyperliquid-trades-worker`) subscribe to the keyless public WebSocket
`wss://api.hyperliquid.xyz/ws` with `{"method":"subscribe","subscription":
{"type":"trades","coin":<COIN>}}`, one connection per coin, app-level
`{"method":"ping"}` every 30 s. Read-only: no key, signature or account endpoint.
WS subscriptions do not draw on the per-IP REST weight budget the universe-positions
sweep (4.11) depends on. Purpose: the Hyperliquid S3 fill archive stopped at
2026-09-26 (the AWS account was closed); these lanes are the forward record of
wallet-attributed prints between the hourly position sweeps.

Rows reuse the v2 `trades` contract: `source="hyperliquid"`, `channel="trades"`,
`event_type="trade"`, `raw_type="ws_trades"` (the wallet-flow lane's fills say
`user_fill` / `userFillsByTime`), `exchange_time` = venue `time`, `received_at` =
plant receipt, `price`/`size` from `px`/`sz`, `trade_id` = `tid`. `side` is the
**taker side** (`B` = taker bought, `A` = taker sold; checked against live prints:
A prints at the bid, B at the ask). Metadata: `users` = `[buyer, seller]` exactly
as the venue lists them (lower-cased), plus `buyer` and `seller` scalars - the
order does NOT depend on `side`; the taker is the buyer when side is B and the
seller when side is A. Also `transaction_hash` (the venue sends an all-zero hash
on some prints; kept as sent), `hyperliquid_coin`, `hyperliquid_side_raw`,
`instrument_id` `perp:hyperliquid:<COIN>USDC`, `canonical_symbol`, `buyer_is_maker`.

- **Every clean row is wallet-attributed.** A print whose `users` is not exactly two
  `0x` + 40-hex addresses gets the parse error `invalid_users` and is quarantined
  by the live gate (section 5). Likewise `missing_trade_id` (no `tid`, the dedupe
  key) and `missing_coin`. Coin names are kept as the venue sends them
  (case-sensitive, e.g. `kPEPE`).
- **`product` is the venue symbol `<COIN>USDC`**, so the curated partition is
  `trades_replayable/.../source=hyperliquid/instrument=BTCUSDC` (ETHUSDC,
  SOLUSDC). The frozen-cohort wallet-fill lane (4.7) partitions as `instrument=BTC`
  (bare coin); the two never share a partition, and a reader must not add them
  (the cohort's fills are a subset of this tape).
- **Subscribe snapshot.** On every subscribe (segment start and any mid-run
  reconnect) the venue first sends its ~30 most recent prints in an ordinary,
  unflagged `trades` frame. The collector marks the first data frame of each
  connection with the plant key `_plant_subscribe_snapshot: true` (visible in raw);
  its prints carry `metadata.subscribe_replay` and, with no sequence to prove
  novelty, are quarantined (`subscribe_replay`), as for Kraken/Coinbase. They stay
  in raw and quarantine: prints inside a reconnect or segment-rotation gap are
  recoverable from there by deduplicating on `tid`.
- **Verdict.** `tid` is unique but neither dense nor monotonic, so the lane is
  `none_native` and scored by `replay_trades_stream_run` (4.3): structurally clean,
  NOT gap-proof. Same rotation loss as every WS lane (~20 s per 30-min segment until
  2026-12-25, see `docs/windows_service.md`;
  partly recoverable from the snapshot prints above).
- **Forward-only.** The public WS has no history; coverage starts at the lane's
  first deploy (2026-10-06) and every uncaptured interval is permanent.
- Raw dirs `hyperliquid_perp_trades_{btc,eth,sol}/`; quarantine/promote/score/offload
  chain identical to the other WS trades lanes.


## 4.16 Optional nonrenewable evidence lease

This is default-off source-qualification infrastructure, not capture authorization.
The existing Bybit BTCUSDT linear depth-50 lane can additionally specify
`session_evidence_lease` (a prepared control directory) and
`session_evidence_trial_id` (1..64 ASCII letters/digits/underscore/hyphen, starting
alphanumeric). CLI names use hyphens. Both require session evidence, a 512 MiB
journal cap and an existing segment deadline no more than 1800 seconds away.
They pass through central ops/segmented dispatch. Example configuration stays
disabled. The separately authorized October 7 live trial spent both slots and
expired with no admitted manifests; its existing lease must never be reset. Legacy unleased evidence retains its prior contract; a lease is mandatory
in the proposed two-segment activation packet, not retroactively in old captures.

An explicit operator preparation command, `python -m crypto_collector.evidence_lease
<new-control-directory> <trial-id>`, creates only unused control state. It does not
activate a lane. Preparation refuses every existing directory, including partial
initialization; capture never initializes, repairs or resets state. Place control
state outside run/offload trees, retain it permanently as spent-budget evidence,
and never clone, replace, delete or repoint it to renew an allocation. Trial ID
plus this single control location is an operator-bound identity, not protection
against an administrator deliberately replacing valid state or creating new trials.

SQLite `BEGIN IMMEDIATE` plus `synchronous=FULL` commits each segment reservation
before optional capture can begin. Exactly two slots each reserve 512 MiB journal
plus 8 MiB metadata: 1040 MiB (1.015625 GiB) total logical file bytes. Every committed
slot remains spent after failure, crash, offload or missing run files; duplicate
run IDs cannot claim again. There are no refunds, retries or automatic renewals.
Failures before a transaction commits never receive a grant. A process-local
previous-writer refusal happens before a new claim; it still belongs in the trial's
coverage-gap denominator. Competing processes may spend a slot and then fail the
cross-process writer lock. Every committed claim remains inventoried, including
such failures. The OS byte lock (Windows) / flock (POSIX) is held through journal
and manifest closure, released on process exit, and never uses PID termination.

The first claim fixes UTC and monotonic deadlines one hour later; subsequent
claims retain both. Clock high-water marks are persisted approximately each
second and at publication. Backward observed clocks, a restart with a lower
monotonic clock, wall/monotonic disagreement over 0.5 seconds, missing/corrupt
state, expired time or spent slots refuse evidence. Detected clock/expiry refusal
is durably terminal when the state database is writable. This is sampling, not
proof that a sub-checkpoint clock excursion never occurred. Two slots within one
hour do not promise two complete 30-minute segments: preparation, gaps and terminal
reference work consume that hour. Raw market collection continues at its existing
cadence even when optional evidence expires; an incomplete segment is unadmitted.

The existing journal daemon performs lease I/O. The leased CLI waits at most two
seconds before opening this segment's market socket; timeout/refusal falls back
to ordinary collection without references. No new journal/DB thread is created
per frame. A stuck setup still occupies the existing writer slot. Producer byte
and queue caps remain enforced. The writer checks time before every write and
publication, and wakes at most every 0.25 seconds when idle. Reference helpers
start no new request after observed expiry, but an already-started public helper
may finish within its existing timeout; its late evidence is refused. An OS I/O
or rename already entered cannot be cancelled at an exact deadline. No plant or
transfer process is stopped. Control-state writes recording refusal are allowed
after the capture deadline; they contain no market payload.

At each admitted start the writer samples at least the configured free-space
floor plus the full 1040 MiB allocation on the run filesystem (conservative for
the second slot). Existing per-journal ongoing probes remain. This does not
reserve space against other writers. Each slot allows one <=7 MiB manifest,
including a partial `manifest.tmp`; exclusive creation plus rename prevents two
copies. A further 1 MiB per slot covers the shared control DB, rollback journal
and one-byte lock. DB page size is 4096, capped at 64 pages; DELETE journaling
keeps DB plus rollback journal below 1 MiB. No WAL or growing event table exists.
This bounds logical file sizes, not cumulative write traffic, filesystem allocation
overhead, underlying market files or artifacts written by other tools. It grants
no retention deletion and does not include unrelated operation logs.

Leased v1/v2 manifests add `evidence_lease`: trial ID, slot, fixed UTC deadline and
reservation/total/metadata byte limits. Offline verification checks this shape,
the 512 MiB journal cap, manifest size and journal timestamps before expiry.
It does not certify the independent control DB's authenticity or reconstruct
missing failed runs from a successful manifest. Admission requires the separately
retained two-slot ledger and inventory of all failures/gaps. Existing manifests
without this optional field remain valid under their prior rules. Source,
economic, account, funding-completeness and holdout gates are unchanged.


### Evidence terminal accounting and operational diagnostics (2026-10-07)

The writer accumulates journal SHA256, byte and row counts as bytes are written,
and makes that accounting available only after flush/fsync/close. Terminal
publication no longer rereads the journal (up to 512 MiB) inside its unchanged
two-second window. Raw files still need terminal hashing; slow I/O can still
refuse publication. Offline verification independently rereads and hashes both
journal and raw files. Manifest shape, admission rules and STANDARDS_VERSION
remain unchanged. Missing manifests from past runs are never retroactively built.

A successful collector subprocess may still have failed optional evidence.
Its ordinary success message now retains up to eight distinct bounded evidence
failure tokens from stderr, without forwarding arbitrary child logs. The failure
appears in the existing ops job result; it does not change ordinary collection
success into an error or grant source admission. Immutable trial expiry is not
extended to finish a second segment: 2 x 1800 seconds plus gaps/HTTP work cannot
fit inside a 3600-second lease. Future capture sizing needs an explicit scope;
these fixes do not renew any allowance or enable another capture.


### Streamed raw accounting and terminal stage diagnostics (2026-10-08, v19)

The October 8 v2 trial spent both slots with no manifest. Run 1 wrote its
terminal record and three reference records, then failed `writer_close_timeout`;
run 2 reached the immutable lease expiry before its terminal record. The
retained token proved only that the shared two-second deadline failed. That
window still held, in order: draining the queued records with per-line lease
checks, the final journal fsync, a free-space probe, a durable control
checkpoint (SQLite, `synchronous=FULL`), a full reread and SHA256 of every raw
file (34 MB for run 1), manifest encoding, a second durable checkpoint, the tmp
write and fsync, a third durable checkpoint and the rename. Which stage consumed
the time on October 8 is not known and cannot be established from a present-day
measurement (a warm reread of that raw file takes about 0.1 s today).

Repair, limited to the default-off evidence lane; cadence, lease length,
admission rules and economic gates unchanged:

- **Streamed raw accounting.** With session evidence enabled, the raw
  `RotatingJsonlSink` keeps a per-file account (path, bytes, rows, SHA256) of
  the exact encoded bytes it hands to each file, marked closed at every roll
  and at shutdown together with whether that close fsynced. The pipeline hands
  the account to the evidence writer only after its sinks closed. Terminal
  publication lists it as `raw_files` after checking that the files on disk
  are exactly the account's files with exactly its sizes; a missing, truncated,
  appended, extra or unclosed file becomes an issue (`raw_file_set_mismatch`,
  `raw_size_mismatch`, `raw_sink_not_closed`), so the manifest is published but
  not admitted. No raw file is reread inside the terminal window. The manifest
  records `raw_accounting` (`mode` streamed or reread, `files_closed`,
  `durable_close`). Library callers with a plain sink keep the legacy reread
  (`mode: reread`). The account binds the manifest to what the producer wrote;
  `verify_session_evidence` is unchanged and still independently rereads and
  rehashes every raw file and the journal, so a disk edit after close is
  refused either way. `durable_close` is false for a buffered
  (`jsonl_fsync: false`) lane; it is recorded, not an admission gate.
- **One durable checkpoint after the drain.** Publication persists the control
  high-water mark once ("at publication"), before manifest encoding. The drain
  keeps the per-line lease check, which itself checkpoints at most once more if
  a second has passed since the last one. The check before the tmp write is
  clock-only (no control I/O); the check before the rename is clock plus a
  read-only control read (no commit, no fsync) that also refuses a trial another
  process has durably stopped meanwhile. Both still refuse an expired lease, and
  a refusal is written durably. An expiry observed before the tmp write creates
  no tmp file; one observed after it leaves the bounded tmp and no manifest.
- **Stage diagnostics.** The writer names where it is. Before the record loop
  (claim, headroom probe, journal open): `capture`. Inside the record loop:
  `queue_wait`, `lease_check`, `headroom`, `journal_write`; after the sentinel:
  `journal_fsync`, `headroom`, `lease_checkpoint`, `raw_accounting`,
  `manifest_encode`, `manifest_write`, `manifest_rename`. On the two-second
  timeout or a terminal-stage exception it logs one extra bounded token,
  `terminal_stage_<stage>`, which the existing ops harvesting retains next to
  the failure reason (for example
  `optional_evidence_unavailable=terminal_stage_raw_accounting,writer_close_timeout`).
  A writer already blocked before `finish()` (for example in a per-line lease
  checkpoint) is named by that call, not as a drain. The writer's own cut-off
  for starting the rename is 0.1 s before the caller's wait expires, so a rename
  that completes inside the wait is a manifest, not a timeout (`published` marks
  it and is never a failure token). A rename syscall that itself stalls past the
  wait is still reported as `writer_close_timeout` with
  `terminal_stage_manifest_rename`; the manifest it leaves is valid and the
  offline verifier decides. A published manifest records `terminal_wait_seconds` (2) and
  `terminal_timing_ms`: `drain` (from `finish()` to the sentinel) and the stages
  completed before encoding. No payload, path or arbitrary log line is
  forwarded, and the only per-frame cost is one SHA256 update per raw line on
  this lane.

The remaining terminal work is the queue drain (with at most one more per-line
checkpoint), one journal fsync, one free-space probe, one control checkpoint, a
glob plus one `stat` per raw file, the manifest write/fsync, one read-only
control read and the rename. A kernel-level stall in any stage before the rename
still refuses evidence, now with its stage named. Missing manifests from past
runs are never rebuilt; the two spent trials stay 0/2 admitted.

## 4.17 Bybit linear universe snapshot (raw-only reference lane) and the alt research panel

**Added 2026-10-13, shipped disabled.** `STANDARDS_VERSION` is unchanged: no schema,
partition layout or replayable verdict changes. The alt panel reuses the Bybit linear
trades/depth lanes exactly (section 4.1/4.3 verdicts, `perp:bybit:<SYMBOL>` instruments,
per-instrument `bybit_perp_{trades,depth}_<symbol>` directories via `source_suffix`,
one promoter per lane).

`bybit-linear-universe-snapshot` is a 4.9-pattern raw-only lane on
`collectors/raw_snapshot.py`: once a day it archives the exact bytes of three payload
families under `raw/market/bybit_linear_universe/<run_id>/raw/`: `instruments_linear_p<n>`
(cursor pagination, bounded at 3 pages; a non-empty cursor on the last page fails the run
as INCOMPLETE with the bytes kept), `instruments_spot` (no pagination; a cursor is a
failure) and `tickers_linear`. Every request has a 1 MiB body cap and a 10 s socket
timeout; the run has a 120 s wall budget after which remaining requests are recorded as
failures without being sent. Neither is an absolute deadline: the socket timeout is per
socket operation and the wall budget is checked between requests, so one slow-dripping
response is bounded by the byte cap and the runner's subprocess timeout (2 h for this
job), after which the run dir has no summary (killed, per 4.9). `retCode` must be a
strict integer 0; category, list shape, string symbols, duplicate symbols within or
across pages and repeated cursors are checked.

`metrics/summary.json` adds `request_count` (requests, not families), `payload_families`,
`linear_pages_fetched`, `linear_pagination_complete`, `payload_fetched_at` (actual request
times; the skeleton's per-payload `fetched_at` is the capture time), and
`panel_membership`/`panel_absent`: for each configured panel symbol, presence in the
instruments and tickers payloads, `status`, `deliveryTime` and `fundingInterval` as seen
in THIS run. Absence is recorded, never fabricated and never a failure, so a delisted
contract cannot break the daily job. Membership is prospective evidence per dated run;
nothing reconstructs historical membership, nothing auto-deletes data, and no replacement
symbol is enabled by code. The tickers payload is a coarse once-a-day reference (OI value,
funding quote and next time, mark, index): a funding quote is not a settlement and a
displayed quote is not an executable fill.

Activation, caps and canary measurements are a separate decision recorded in a local,
untracked rollout ticket, not in this repo.

## 4.18 Bounded stage-one alt canary controls (default off)

**Added 2026-10-13, shipped default-off.** `STANDARDS_VERSION` is unchanged: no schema,
partition layout or replayable verdict changes. The controls add a sidecar control
directory, one optional job arg and two operational fields; raw, clean and curated
contracts are untouched. Module `crypto_collector.canary`; runbook
`docs/alt_canary_runbook.md`.

**One immutable attempt.** `python -m crypto_collector.canary prepare <dir> <id> --config
<ops json> --symbol <SYMBOL> --job <name>...` creates control state only (SQLite, DELETE
journaling, 4 KiB pages, at most 2048 pages, plus a `receipts/` directory) and refuses any
existing directory. Each attempt carries a hard grant ceiling (eight times the planned
count of segments; refused at `prepare` if that would not fit the DB): segments can end
early and the runner re-dispatches on its cadence, so a flapping lane reaches the
ceiling and the attempt stops durably (`canary_grants_exhausted`) instead of wedging its
control plane. It admits at most one `bybit-trades-worker`, one `bybit-depth-worker`
and the `bybit-linear-universe-snapshot` job; every other job type is refused, so ticker,
liquidation, replacement-symbol or second-symbol lanes cannot join a canary by config.
Each admitted job row is digested (name, type, interval, args; `enabled` excluded) and the
worker's own digest must match at every claim (`canary_identity`), so an edited lane is
refused rather than silently governed. Stream lanes must be the fixed symbol, `linear`,
their own `source_suffix`, `normalized_parquet:false`, no midnight rotation and
`max_segment_seconds` in (0, 1800]. There is no reset, refund, renewal or retry API; a
finished attempt stays on disk as evidence and a new attempt is a new prepared directory.

**Duration.** The first grant fixes a UTC and a monotonic deadline `max_seconds` later
(default 24 h). A claim within `MIN_CLAIM_SECONDS` (60 s) of the deadline is refused
(`canary_expiring`); at or after it the attempt is durably stopped (`canary_expired`).
Workers clamp every segment deadline to the canary deadline, check wall and monotonic
clocks before every frame (a reversal, or a wall/monotonic disagreement over 0.5 s plus
1 % of the gap since the last sample, is a durable `canary_clock` stop; cross-process
comparisons sample the clocks under the DB lock so a sibling lane's checkpoint can never
look like the future) and tell the receive loop to end an idle wait at the deadline, so an
idle lane stops without waiting for its idle timeout. These are bounds on the
worker's own loop; process start-up, OS calls, an already-entered fsync or rename, the
runner's dispatch cadence and subprocess teardown are **not an unconditional wall bound**
and are reported, never assumed. A refused worker writes `canary_refused:<reason>` to its
heartbeat and job-run message, then holds its pool slot for `canary_hold_seconds`
(default: the lane's `max_segment_seconds`, at most 7200 s) so the runner's re-dispatch
is not a spawn loop; the lane still has to be disabled by config.

**Shared bytes.** `max_bytes` (default 2 GiB) covers every file the admitted lanes write
under their run directories: raw, clean, quarantine, metrics, replay summaries and the
universe snapshot's gzipped bodies and summary. 32 MiB is reserved for the control DB and
receipts. A control DB that cannot be opened or written refuses the claim or ends the
segment (`canary_control_db`); transient lock contention retries, then refuses with
`canary_control_busy` and a 30 s hold (claim, run binding and close all retry). Neither
crashes a worker past its hold. A segment that ends within 60 s of its start holds the
slot for the rest of that minute (on the exception path too; `canary_hold_seconds`
caps it, 0 disables it), so a venue outage spends the grant ceiling at most once a
minute per lane. The control-DB schema carries its own `VERSION` (2), checked by every
surface that opens it; a directory prepared by another build is refused as
`canary_corrupt`, never reinterpreted. That sidecar version is not `STANDARDS_VERSION`:
the control DB and receipts are operational control state, not plant data. Stream grants reserve 16 MiB chunks **before** writing plus 1 MiB per segment;
a frame is admitted only while the open grant still covers a 4 MiB margin (inbound frames
are capped at 1 MiB on canary lanes; raw plus fan-out plus a metrics row is assumed to
fit 4x). Bytes are accounted from the sinks' own counters after each frame; if a frame
ever exceeds the margin the grant is overshot by that one frame, the segment stops at
once and the receipt records `overshoot_bytes`. The universe lane reserves a fixed 6 MiB
(five 1 MiB bodies plus summary) and is charged what it wrote. Up to one chunk per open
stream grant is in flight (reserved, unwritten) at any moment. Reservations are
`BEGIN IMMEDIATE` transactions on the shared DB; the pool can never be overbooked, and a
lane that cannot get a margin-sized chunk ends its segment (`canary_budget`) while the
attempt stays open until closed consumption alone leaves less than one minimal segment
(`canary_exhausted`, durable). Segment-end or day-end checks are not the byte cap;
compression is not assumed. Curated copies are not counted: preflight refuses a config
whose promoter or scorer jobs are enabled for a canary source directory, so promotion
stays gated for the canary.

**Headroom.** Every chunk reservation samples free space on the run filesystem and
requires `floor + (pool - closed consumption)`; a shortfall is a durable
`canary_headroom` stop. `preflight` requires `floor + unspent pool + 256 MiB` external
overhead (allocation granularity, ops logs, runner stdout) on every lane output root and
reports the pool-cap arithmetic (`enabled lanes + pending canary lanes + 2` against both
runner scripts). All of it is a sample at the time of the call, never a reservation or
an allocation; activation needs a fresh preflight.

**Exact-worker stop.** A grant records the worker's own pid (the interpreter, not the
venv launcher stub) and its kernel creation time. Liveness is three-valued: that exact
process runs, it is gone or the pid was reused, or it cannot be opened (unknown, e.g. a
non-elevated shell looking at SYSTEM workers). Unknown is never treated as exited: it
blocks a lane claim, finalization and a stop's exit verification. `stop` is a dry run
unless `--apply` (durable stop, then a bounded wait for recorded writers to close);
`--terminate` terminates only still-alive recorded writers through a handle whose
creation time is re-checked before `TerminateProcess` and whose kernel image path must
equal the image the worker recorded for itself at claim (POSIX: SIGTERM after the same
checks); a control-DB row naming any other process, or without a recorded image, is
refused (`image_mismatch`, `image_unrecorded`). The control directory
should be restricted to SYSTEM and Administrators (runbook). No pid-only lock, no process-name or tree sweep, no action on any other plant
worker, no runner restart.

**Receipts.** Each grant closes with an exclusive-create, fsynced JSON receipt (run
path, reason, replayable verdict as scored by the lane, reserved/accounted/measured/
overshoot bytes, per-file sizes, process identity). A receipt that cannot be written
closes the grant as `<reason>:receipt_failed:<error>` and the final receipt lists it as
unverified. `finalize` writes the immutable `receipt.json` only when the attempt is
terminal, every grant is closed (provably dead writers are closed as `abandoned`, charged
what their run directory holds) and no writer is alive or unknown. Partial runs are
preserved exactly as the sinks left them; a stop never reclaims, offloads or deletes.
`metrics/summary.jsonl` rows gain `stop_reason` (null on every ordinary lane) and the
segment result gains `segment_reason` (deadline, limit, the budget's reason, unexpected_end
or the exception type), which is the receipt's `reason`.

Activation, caps and canary measurements remain a separate owner decision recorded
outside this repo; the runbook lists the exact finite checklist.
