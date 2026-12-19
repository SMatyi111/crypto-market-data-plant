# Crypto Market Data Plant

[![CI](https://github.com/SMatyi111/crypto-market-data-plant/actions/workflows/ci.yml/badge.svg)](https://github.com/SMatyi111/crypto-market-data-plant/actions/workflows/ci.yml)

Research-grade public crypto market data collection for a Windows workstation.

This repo is a data plant, not a trading bot. It runs public collectors, writes durable segmented raw chunks, replays and quality-checks them, quarantines bad chunks, and promotes good chunks into deterministic curated datasets for research.

## Documentation Map

- [`STANDARDS.md`](STANDARDS.md) — the canonical data contract (schemas, layout, replayability, retention)
- [`ROADMAP.md`](ROADMAP.md) — plans, open work items, dated operational checks
- [`docs/HISTORY.md`](docs/HISTORY.md) — resolved-work narrative (root causes and design decisions)
- [`docs/windows_service.md`](docs/windows_service.md) — live-deployment runbook (scheduled task, redeploy, health)

## Design Goals

- collect continuously from public endpoints
- resume automatically on Windows boot
- log every operational event and job result
- keep raw, clean, quarantine, normalized, curated, and ops data separated
- promote only replayable data into research storage
- never include API keys, signed endpoints, live orders, paper trading, or model experiments

## Supported Production Feeds

**Current lane table with research-grade status:** [`docs/lanes.md`](docs/lanes.md)
(33 enabled lanes as of 2026-09-09; owner directive: stabilize this set).

The maintainer deployment has **33 enabled collection lanes** across eight venues:
the BTC market/text lanes, Binance open interest and Bybit/OKX liquidations for
BTC/ETH/SOL, two options-snapshot reference lanes, and one frozen-cohort
Hyperliquid wallet-flow lane for BTC, ETH and SOL plus a daily leaderboard snapshot. The public `ops.live.example.json` ships with only the
Binance `BTCUSDT` spot lanes enabled — every other lane is included
`enabled: false` as the recipe, except the Hyperliquid wallet-flow lane, which
requires a local cohort file and therefore ships with no public recipe; flip
lanes on per lane when you want them.

| Venue   | Market | Trades | Depth | Gap-detection class |
| ------- | ------ | ------ | ----- | ------------------- |
| Binance | spot `BTCUSDT` + `BTCUSDC` | ✅ | ✅ | both = `sequence` (gap-proof; depth REST-anchored with a leading synthesized snapshot row) |
| Binance | USDT-M perp `BTCUSDT` (REST polling) | ✅ aggTrades | ✅ snapshots | trades = `sequence` (persisted cursor, gap-proof); depth = `none_native`; plus a `funding` lane (premiumIndex mark/index/funding) |
| Coinbase | spot `BTC-USD` | ✅ | ✅ | trades = `sequence`; depth = `none_native` |
| Kraken  | spot `BTC/USD` | ✅ | ✅ | trades = `sequence`; depth = `checksum` (CRC32) |
| Bybit   | spot + linear perp `BTCUSDT` | ✅ | ✅ | trades = `none_native`; depth = `sequence` (`data.u` +1) |
| MEXC    | spot `BTCUSDT` | ✅ | ✅ | both = `none_native` (protobuf transport) |
| OKX     | spot + linear perp `BTC-USDT` | ✅ | ✅ | trades = `none_native`; depth = `sequence` (`prevSeqId`/`seqId` linked chain) |
| Hyperliquid | public frozen-wallet perp fills (`BTC`/`ETH`/`SOL`) | ✅ REST polling | — | `none_native`; composite `(wallet, trade_id)` dedup, explicit event/receipt time |
| Hyperliquid | public perp trade tape with `[buyer, seller]` wallets (`BTC`/`ETH`/`SOL`, since 2026-10-06) | ✅ WS `trades` | — | `none_native`; every clean print wallet-attributed (STANDARDS 4.15) |

Perp lanes are tagged `perp:<venue>:<symbol>` and write to their own
`<venue>_perp_<dataset>` lanes, so perp never mixes with spot. Two venue notes
(verified live, see [`ROADMAP.md`](ROADMAP.md) constraints): the Binance USDT-M
futures *websocket* is jurisdiction-blocked from the maintainer's location (REST
is fine — hence the REST-polling lanes), and Coinbase `BTC-USDC` is delisted.

Kalshi public crypto binary-option quote snapshots are also implemented as a REST
collector (`kalshi_crypto_quotes`). This lane is not an order book or trade feed:
it samples public `/series` and `/markets` responses, writes raw API payloads, and
normalizes side-specific `YES`/`NO` quote telemetry. No orders are placed and no
credentials are required. See
[`docs/kalshi_crypto_binary_options.md`](docs/kalshi_crypto_binary_options.md).

Two **text-capture lanes** (`text-rss`, `text-reddit` — [`STANDARDS.md`](STANDARDS.md)
§4.6) capture public natural-language text rather than market data: five crypto
news RSS/Atom feeds via conditional GET, and a fixed subreddit list's `/new`
posts + comments via a read-only Reddit OAuth client-credentials app (no account
password; the app credentials live outside the repo). Raw text only at capture —
per-row envelope (`source`, `source_id`, platform-claimed `source_ts`,
authoritative plant-clock `ingestion_ts`, poll metadata, untouched raw payload),
dedup key `(source, source_id, content_hash)` with edits retained as new rows,
curated to `curated/research/text` through the standard quarantine → promote
chain. Shipped `enabled: false` in the example config.

`none_native` lanes are curated as *structurally clean*, **not** gap-proof — see
[`STANDARDS.md`](STANDARDS.md) §4.3. The mock feed exists only for local smoke
tests.

The Hyperliquid lane is read-only and keyless. It polls `userFillsByTime` for a
local frozen 10-wallet cohort, preserves public wallet identity in trade metadata,
and records a per-wallet completeness/freshness state. The cohort file and archive
remain local; the public repository contains only the collector contract and tests.

**MEXC** retired its JSON websocket on 2025-08-04, so its public market data is
**Protocol Buffers** on `wss://wbs-api.mexc.com/ws` — the only binary-transport venue
here. Frames are decoded through vendored, generated protobuf bindings (the MEXC lane
needs the `protobuf` runtime: `pip install -e ".[mexc]"`); the JSON ack/PING frames are
unchanged. Both MEXC lanes are `none_native`: the aggregated-deals stream has no
per-trade id, and limit-depth pushes independent full top-N books (each a snapshot)
whose `version` is kept as metadata but not used to prove gaplessness. The vendored
schema was validated against live frames on 2026-06-09 and both lanes have been
collecting and promoting clean curated data since (see
[`src/crypto_collector/proto/mexc/README.md`](src/crypto_collector/proto/mexc/README.md)).

## Data Contract

[`STANDARDS.md`](STANDARDS.md) is the canonical contract: datasets, on-disk
layout, event schemas, the precise definition of "replayable" per feed class,
the per-lane `gap_detection` tag, retention, and the consumer API (read curated,
check the manifest, pin `schema_version`). Read it before building anything that
consumes this data.

## Data Availability

This repository ships collection, quality-control, and curation code only. It does
not include archive data, logs, local manifests, notebooks, private research
outputs, credentials, or signed endpoint code.

The maintainer deployment runs on a Windows workstation with archive root
`G:\market_archive` (NVMe — cut over from `D:\market_archive` on 2026-06-08
because the D: disk couldn't keep up with concurrent collection; the old D:
tree is retained read-only as history). Aged raw runs are verify-moved to a
cold tier by the `archive-offload` ops job: cold tier = `I:\market_archive_cold`
since 2026-09-17 (mirrored additively to J:); `D:\market_archive_cold` holds the
cold runs offloaded 2026-06-14..2026-09-17 and is static. If an
interrupted run remains outside both promotion and quarantine indexes through
the full offload-age window, the same job writes a bounded diagnostics bundle,
classifies it as `aged_unaccounted`, and only then permits the existing
byte-verified cold move. Raw is preserved; the backstop never deletes an
unverified copy. The
data-plant startup task was installed on 2026-05-25 and has been collecting
continuously under the archive contract documented below.

Local archive status is reported by:

```powershell
market-data-plant research-manifest --archive-root G:\market_archive --output-root G:\market_archive\curated\research\manifests
```

In the live deployment, manifests are written under
`G:\market_archive\curated\research\manifests`. Do not use
`G:\market_archive\manifests` as the live-readiness location unless a local ops
config explicitly points there; that path is from older/manual runs.

Generated manifest files are local operational artifacts and are intentionally
not tracked in git.

## Archive Layout

Default archive root (also the live root; override with the env vars below):

```text
G:\market_archive
```

Main outputs:

```text
G:\market_archive
  raw\
    market\
      <lane>\<run_id>\                 # lane = <venue>_<dataset>[_<suffix>]
        raw\messages.jsonl            # every WS frame, fsync per line, size-rotated
        clean\events.jsonl            # normalized events that passed the live gate
        quarantine\events.jsonl       # normalized events that failed, with reasons
        snapshots\book_snapshot.json  # depth REST anchor (Binance depth only)
        metrics\summary.jsonl
        metrics\replay_summary.json   # curation verdict (replayable + gap_detection)
  normalized\                         # all runs, pre-curation Parquet
    market\schema_version=v2\source=<venue>\instrument=<canonical>\event_date=YYYY-MM-DD\   # depth
    trades\schema_version=v2\source=<venue>\instrument=<canonical>\event_date=YYYY-MM-DD\
    binary_options\schema_version=v2\source=kalshi\instrument=<market_ticker_side>\event_date=YYYY-MM-DD\
  curated\
    research\
      market_replayable\schema_version=v2\source=<venue>\instrument=<canonical>\event_date=YYYY-MM-DD\   # depth
      trades_replayable\schema_version=v2\source=<venue>\instrument=<canonical>\event_date=YYYY-MM-DD\
      funding\schema_version=v2\source=<venue>\instrument=<canonical>\event_date=YYYY-MM-DD\   # perp funding/mark-price
      kalshi_crypto_binary_options\  # discovery reports
      manifests\                    # research_manifest_latest.* and snapshots
  quarantine\
    market\<lane>\
  ops\
    heartbeat.json
    heartbeat_history.jsonl
    job_runs.jsonl
    runner.log
    worker_events.jsonl
```

Raw/quarantine lane directories are `<venue>_<dataset>[_<suffix>]` —
`binance_depth`, `binance_trades`, `coinbase_trades`, `coinbase_depth`,
`kraken_trades`, `kraken_depth`, `bybit_trades`, `bybit_depth`, `mexc_trades`,
`mexc_depth`, `okx_trades`, `okx_depth`, plus an optional per-instrument suffix
(`binance_trades_btcusdc`). Perp lanes get their own `<venue>_perp_<dataset>`
directories (`bybit_perp_trades`, `okx_perp_depth`, `binance_perp_trades`,
`binance_perp_depth`, `binance_perp_funding`) so perp never mixes with spot.
Depth lanes promote into
`market_replayable`; trades lanes promote into `trades_replayable`. Since the
`schema_version=v2` cutover, normalized and curated Parquet carry an
`instrument=<canonical>` partition (the sanitized canonical symbol, e.g.
`BTC-USDT`), so you can pull by `(venue, instrument, event_date)` straight off the
path; legacy `v1` data (venue-only) coexists for pre-cutover history. See
[`STANDARDS.md`](STANDARDS.md) §2 for the full layout contract.

Override roots with environment variables:

- `MARKET_DATA_ARCHIVE_ROOT`
- `MARKET_DATA_OUTPUT_ROOT`
- `MARKET_DATA_NORMALIZED_ROOT`
- `MARKET_DATA_CURATED_ROOT`
- `MARKET_DATA_OPS_ROOT`

## Setup

```powershell
python -m venv .venv
.\.venv\Scripts\activate
pip install -e ".[dev]"
```

`[dev]` includes the `protobuf` runtime, so the MEXC tests run out of the box. To run
a live MEXC worker without the dev extras, install the `[mexc]` extra instead
(`pip install -e ".[mexc]"`).

Check the installation:

```powershell
market-data-plant state
market-data-plant mock --count 5
pytest -q
```

## Manual Collection

Run one Binance depth segment:

```powershell
market-data-plant binance-depth-worker --symbol btcusdt --speed 100ms --segment-count 5000 --max-segments 1
```

Run one Binance trade segment:

```powershell
market-data-plant binance-trades-worker --symbol btcusdt --channel trade --segment-count 300 --max-segments 1 --no-jsonl-fsync --no-normalized-parquet
```

Other venue workers (same `--segment-count` / `--max-segments` / `--cooldown-seconds`
/ `--output-root` / `--ops-root` / `--worker-name` flags). Venue symbol formats
differ — Coinbase/Kraken are separated (`BTC-USD`, `BTC/USD`), Bybit/Binance are not:

```powershell
market-data-plant coinbase-trades-worker --symbol BTC-USD --channel matches --max-segments 1
market-data-plant coinbase-depth-worker  --symbol BTC-USD --channel level2_50 --max-segments 1
market-data-plant kraken-trades-worker   --symbol BTC/USD --channel trade --max-segments 1
market-data-plant kraken-depth-worker    --symbol BTC/USD --channel book --max-segments 1
market-data-plant bybit-trades-worker    --symbol BTCUSDT --channel publicTrade --max-segments 1
market-data-plant bybit-depth-worker     --symbol BTCUSDT --channel orderbook.50 --max-segments 1
market-data-plant okx-trades-worker      --symbol BTC-USDT --max-segments 1
market-data-plant okx-depth-worker       --symbol BTC-USDT --max-segments 1
```

Bybit and OKX accept `--market spot|linear` (default `spot`); `linear` collects the
USDT perp into the venue's `_perp_` lanes tagged `perp:<venue>:<symbol>`. Binance
USDT-M perp data is collected by REST polling (the futures websocket is blocked from
the maintainer's location):

```powershell
market-data-plant binance-futures-rest-worker --symbol BTCUSDT --stream trades  --max-segments 1
market-data-plant binance-futures-rest-worker --symbol BTCUSDT --stream depth   --max-segments 1
market-data-plant binance-futures-rest-worker --symbol BTCUSDT --stream funding --max-segments 1
```

MEXC is protobuf-only (`pip install -e ".[mexc]"` for the `protobuf` runtime). The
worker builds the full topic from the channel prefix plus `--interval` (trades) or
`--depth` (depth):

```powershell
market-data-plant mexc-trades-worker --symbol BTCUSDT --interval 100ms --max-segments 1
market-data-plant mexc-depth-worker  --symbol BTCUSDT --depth 20 --max-segments 1
```

Kalshi crypto binary market discovery and quote snapshots:

```powershell
market-data-plant kalshi-discover-crypto --target-assets BTC ETH --target-frequencies fifteen_min hourly
market-data-plant kalshi-collect-crypto-quotes --sample-count 120 --poll-interval-seconds 5 --stale-after-seconds 3
market-data-plant kalshi-summarize-crypto-quotes --input-path G:\market_archive\raw\market\kalshi_crypto_quotes\<run_id>
```

Kalshi collection writes raw REST envelopes to
`raw\market\kalshi_crypto_quotes\<run_id>\raw\messages.jsonl`, normalized
side-specific rows to `clean\events.jsonl`, and Parquet to
`normalized\binary_options\schema_version=v2\source=kalshi\...`. Quote updates are
counted per `symbol` by subsequent `quote_id` transitions; the first observed state
is not counted as an update, and repeated snapshots are labeled as repeated/stale
instead of inferred as live changes.

Two cross-cutting lane flags (both default to legacy behavior, so the live BTC
collector is unaffected):

- `--source-suffix <name>` — write to a per-instrument lane
  `<venue>_<dataset>_<name>` instead of the bare lane. Empty preserves the legacy
  single-symbol layout.
- `--rotate-at-midnight` — end the run at the UTC day boundary instead of after
  `--segment-count` frames, so a run directory never straddles two `event_date`s.
  `--segment-count` then acts as a soft memory cap.

## Continuous Ops

Copy the example manifest if you need local edits:

```powershell
Copy-Item .\ops.live.example.json .\ops.live.local.json
```

Start the runner manually:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\run_ops_runner.ps1
```

Install automatic resume on Windows startup from an elevated PowerShell:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\install_startup_task.ps1
```

If you cannot use an elevated shell, install a per-user logon task:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\install_startup_task.ps1 -TriggerMode Logon
```

## Health And Curation

```powershell
market-data-plant health --config .\ops.live.example.json
market-data-plant book-sync-health --source-root G:\market_archive\raw\market\binance_depth
market-data-plant backfill-replay --source-root G:\market_archive\raw\market\binance_depth --limit 50
# score jobs skip runs younger than --min-age-hours (default 1 h; they may still be
# receiving events). Pass --min-age-hours 0 only for a deliberate full re-score.
market-data-plant quarantine-runs --source-root G:\market_archive\raw\market\binance_depth --quarantine-root G:\market_archive\quarantine\market\binance_depth
market-data-plant promote-replayable --source-root G:\market_archive\raw\market\binance_depth --target-root G:\market_archive\curated\research\market_replayable
market-data-plant research-manifest --archive-root G:\market_archive --output-root G:\market_archive\curated\research\manifests
market-data-plant cleanup --raw-days 14
# repair runs promoted from a partial segment (dry-run; add --apply per lane after reading the report).
# --cold-root takes ONE root: I:\... for runs offloaded since 2026-09-17, D:\... for runs offloaded before.
market-data-plant repromote-short-runs --target-root G:\market_archive\curated\research\trades_replayable --cold-root I:\market_archive_cold\raw\market
```

The quarantine → promote chain is per-lane: point `--source-root` at any lane
directory (`...\raw\market\<lane>`) and the matching `--target-root`. Depth lanes
promote into `curated\research\market_replayable`; trades lanes into
`curated\research\trades_replayable`. In the live deployment the ops runner does
this automatically per enabled lane — these commands are for manual/backfill use.

`cleanup` is dry-run by default. It removes files only when `--apply` is passed;
per-dataset retention is set via the cleanup job's `raw_policy`
(`market/<lane>=<days>`).

## Publication Safety

Before publishing:

```powershell
git status --short
pytest -q
```

Do not commit:

- `.env`
- `ops.live.local.json`
- archive data
- logs
- notebooks or one-off research outputs
- API keys or credentials
- live-order or signed-endpoint code

See [docs/publication_safety.md](docs/publication_safety.md).
