from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import crypto_collector.cli as cli
from crypto_collector.cli import _job_args
from crypto_collector.collectors.hyperliquid_wallet_flow import (
    HyperliquidWalletFillNormalizer,
    HyperliquidWalletFlowPoller,
    load_wallet_flow_cohort,
    scan_durable_wallet_fills,
)
from crypto_collector.models import RawMessage
from crypto_collector.ops import COLLECTOR_JOB_TYPES
from crypto_collector.replay import replay_wallet_flow_run


ADDRESS_A = "0x" + "1" * 40
ADDRESS_B = "0x" + "2" * 40
START = datetime(2026, 8, 9, tzinfo=UTC)


def _write_cohort(path: Path) -> None:
    path.write_text(
        json.dumps(
            {
                "prospective_start_at": START.isoformat(),
                "target_coins": ["BTC", "ETH", "SOL"],
                "wallets": [
                    {"address": ADDRESS_A, "candidate_rank": 2, "cohort_rank": 1},
                    {"address": ADDRESS_B, "candidate_rank": 5, "cohort_rank": 2},
                ],
            }
        ),
        encoding="utf-8",
    )


def _fill(*, trade_id: int, timestamp_ms: int, coin: str = "BTC") -> dict:
    return {
        "coin": coin,
        "px": "100000",
        "sz": "0.01",
        "side": "B",
        "time": timestamp_ms,
        "startPosition": "0",
        "dir": "Open Long",
        "closedPnl": "0",
        "hash": "0xabc",
        "oid": 10,
        "crossed": True,
        "fee": "0.5",
        "tid": trade_id,
        "feeToken": "USDC",
    }


def test_load_cohort_and_normalize_fill(tmp_path: Path) -> None:
    path = tmp_path / "cohort.json"
    _write_cohort(path)
    cohort = load_wallet_flow_cohort(path)
    assert [wallet.address for wallet in cohort.wallets] == [ADDRESS_A, ADDRESS_B]
    assert cohort.target_coins == {"BTC", "ETH", "SOL"}

    payload = _fill(trade_id=123, timestamp_ms=int(START.timestamp() * 1000))
    payload.update(
        {
            "_wallet": ADDRESS_A,
            "_candidate_rank": 2,
            "_cohort_rank": 1,
            "_trade_key": f"{ADDRESS_A}:123",
            "_prospective_start_at": START.isoformat(),
            "_cohort_sha256": cohort.sha256,
        }
    )
    event = HyperliquidWalletFillNormalizer().normalize(
        RawMessage(source="hyperliquid", received_at=START, payload=payload)
    )
    assert event.product == "BTC"
    assert event.side == "buy"
    assert event.trade_id == f"{ADDRESS_A}:123"
    assert event.sequence is None
    assert event.metadata["wallet"] == ADDRESS_A
    assert event.metadata["instrument_id"] == "perp:hyperliquid:BTCUSDC"
    assert event.metadata["canonical_symbol"] == "BTC/USDC-PERP"


def test_poller_deduplicates_and_isolates_one_wallet_error(tmp_path: Path) -> None:
    cohort_path = tmp_path / "cohort.json"
    _write_cohort(cohort_path)
    cohort = load_wallet_flow_cohort(cohort_path)
    now = datetime(2026, 8, 9, 0, 1, tzinfo=UTC)
    timestamp_ms = int(now.timestamp() * 1000) - 1_000

    def fetch(payload):
        if payload["user"] == ADDRESS_B:
            raise RuntimeError("temporary failure")
        return [_fill(trade_id=7, timestamp_ms=timestamp_ms)]

    poller = HyperliquidWalletFlowPoller(
        cohort=cohort,
        source_root=tmp_path / "raw" / "hyperliquid_wallet_flow",
        state_path=tmp_path / "state.json",
        fetch=fetch,
        request_pause_seconds=0,
        clock=lambda: now,
    )
    first, more_pending = asyncio.run(poller.poll())
    second, _ = asyncio.run(poller.poll())
    assert more_pending is False
    assert len(first) == 1
    assert first[0]["_trade_key"] == f"{ADDRESS_A}:7"
    assert second == []
    state = json.loads((tmp_path / "state.json").read_text(encoding="utf-8"))
    assert state["last_poll_complete"] is False
    assert state["poll_error_count"] == 2
    assert state["duplicate_count"] == 1
    assert state["per_wallet"][ADDRESS_B]["last_response_complete"] is False


def test_capped_response_pages_forward_instead_of_stalling(tmp_path: Path) -> None:
    cohort_path = tmp_path / "cohort.json"
    _write_cohort(cohort_path)
    cohort = load_wallet_flow_cohort(cohort_path)
    base_ms = int(START.timestamp() * 1000)
    now = datetime(2026, 8, 9, 0, 5, tzinfo=UTC)

    ledger = [
        _fill(trade_id=1, timestamp_ms=base_ms + 1_000),
        _fill(trade_id=2, timestamp_ms=base_ms + 2_000),
        _fill(trade_id=3, timestamp_ms=base_ms + 3_000),
        _fill(trade_id=4, timestamp_ms=base_ms + 4_000),
    ]

    def fetch(payload):
        if payload["user"] != ADDRESS_A:
            return []
        window = [fill for fill in ledger if fill["time"] >= payload["startTime"]]
        return window[:3]  # server truncates at its cap (3 here)

    poller = HyperliquidWalletFlowPoller(
        cohort=cohort,
        source_root=tmp_path / "raw" / "hyperliquid_wallet_flow",
        state_path=tmp_path / "state.json",
        fetch=fetch,
        request_pause_seconds=0,
        response_cap=3,
        clock=lambda: now,
    )
    first, _ = asyncio.run(poller.poll())
    # The boundary-timestamp fill (tid=3) is dropped from the truncated page but
    # the high-water advances to it, so the next poll re-enters at the boundary.
    assert [fill["tid"] for fill in first] == [1, 2]
    assert poller.highwater[ADDRESS_A] == base_ms + 3_000
    state = json.loads((tmp_path / "state.json").read_text(encoding="utf-8"))
    assert state["last_poll_complete"] is False
    assert state["per_wallet"][ADDRESS_A]["last_response_capped"] is True
    assert state["per_wallet"][ADDRESS_A]["last_response_complete"] is False
    assert state["poll_error_count"] == 0

    second, _ = asyncio.run(poller.poll())
    assert [fill["tid"] for fill in second] == [3, 4]
    state = json.loads((tmp_path / "state.json").read_text(encoding="utf-8"))
    assert state["last_poll_complete"] is True
    assert state["per_wallet"][ADDRESS_A]["last_response_capped"] is False


def test_capped_single_timestamp_page_is_an_error_not_data_loss(tmp_path: Path) -> None:
    cohort_path = tmp_path / "cohort.json"
    _write_cohort(cohort_path)
    cohort = load_wallet_flow_cohort(cohort_path)
    base_ms = int(START.timestamp() * 1000)
    now = datetime(2026, 8, 9, 0, 5, tzinfo=UTC)

    def fetch(payload):
        if payload["user"] != ADDRESS_A:
            return []
        return [
            _fill(trade_id=index, timestamp_ms=base_ms + 1_000) for index in range(3)
        ]

    poller = HyperliquidWalletFlowPoller(
        cohort=cohort,
        source_root=tmp_path / "raw" / "hyperliquid_wallet_flow",
        state_path=tmp_path / "state.json",
        fetch=fetch,
        request_pause_seconds=0,
        response_cap=3,
        clock=lambda: now,
    )
    emitted, _ = asyncio.run(poller.poll())
    assert emitted == []
    assert ADDRESS_A not in poller.highwater
    state = json.loads((tmp_path / "state.json").read_text(encoding="utf-8"))
    assert state["poll_error_count"] == 1
    assert "single-timestamp" in state["per_wallet"][ADDRESS_A]["last_error"]


def test_scan_partial_run_prevents_cross_run_duplicate(tmp_path: Path) -> None:
    source_root = tmp_path / "hyperliquid_wallet_flow"
    events = source_root / "20260809_000100" / "clean" / "events.jsonl"
    events.parent.mkdir(parents=True)
    trade_key = f"{ADDRESS_A}:99"
    events.write_text(
        json.dumps(
            {
                "trade_id": trade_key,
                "metadata": {
                    "wallet": ADDRESS_A,
                    "hyperliquid_timestamp_ms": int(START.timestamp() * 1000) + 1_000,
                },
            }
        )
        + "\n",
        encoding="utf-8",
    )
    seen, highwater = scan_durable_wallet_fills(
        source_root,
        prospective_start_at=START,
    )
    assert seen == {trade_key}
    assert highwater[ADDRESS_A] == int(START.timestamp() * 1000) + 1_000


def test_cli_and_ops_thread_every_wallet_flow_field(tmp_path: Path, monkeypatch) -> None:
    assert "hyperliquid-wallet-flow-worker" in COLLECTOR_JOB_TYPES
    cohort_path = tmp_path / "cohort.json"
    _write_cohort(cohort_path)
    args = _job_args(
        SimpleNamespace(
            job_type="hyperliquid-wallet-flow-worker",
            args={
                "cohort_path": str(cohort_path),
                "poll_interval_seconds": 45.0,
                "request_pause_seconds": 0.25,
                "overlap_seconds": 600.0,
                "response_cap": 1234,
                "twap_every_polls": 3,
                "segment_count": 777,
                "max_segments": 1,
                "cooldown_seconds": 0.0,
                "output_root": str(tmp_path / "raw"),
                "ops_root": str(tmp_path / "ops"),
                "worker_name": "hl-test",
                "max_delay_ms": 456000,
                "max_future_skew_ms": 4000,
                "max_clock_skew_ms": 456000.0,
                "jsonl_fsync": False,
                "normalized_parquet": False,
            },
        )
    )
    captured = {}

    async def fake(segment_args):
        for name in (
            "cohort_path",
            "poll_interval_seconds",
            "request_pause_seconds",
            "overlap_seconds",
            "response_cap",
            "twap_every_polls",
            "max_delay_ms",
            "max_future_skew_ms",
            "max_clock_skew_ms",
            "jsonl_fsync",
            "normalized_parquet",
        ):
            captured[name] = getattr(segment_args, name)
        return {"run_path": str(tmp_path / "run"), "clean_events": 0, "replayable": False}

    monkeypatch.setattr(cli, "collect_hyperliquid_wallet_flow_segment", fake)
    cli.run_hyperliquid_wallet_flow_worker(args)
    assert captured == {
        "cohort_path": cohort_path,
        "poll_interval_seconds": 45.0,
        "request_pause_seconds": 0.25,
        "overlap_seconds": 600.0,
        "response_cap": 1234,
        "twap_every_polls": 3,
        "max_delay_ms": 456000,
        "max_future_skew_ms": 4000,
        "max_clock_skew_ms": 456000.0,
        "jsonl_fsync": False,
        "normalized_parquet": False,
    }


def _write_clean_run(run_dir: Path, rows: list[dict]) -> None:
    events = run_dir / "clean" / "events.jsonl"
    events.parent.mkdir(parents=True)
    events.write_text(
        "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8"
    )


def _clean_row(
    *, wallet: str | None, event_ms: int, received_ms: int | None = None
) -> dict:
    event_at = datetime.fromtimestamp(event_ms / 1000, tz=UTC)
    received_at = datetime.fromtimestamp(
        (received_ms if received_ms is not None else event_ms) / 1000, tz=UTC
    )
    metadata = {"hyperliquid_timestamp_ms": event_ms}
    if wallet is not None:
        metadata["wallet"] = wallet
    return {
        "source": "hyperliquid",
        "product": "BTC",
        "trade_id": f"{wallet}:{event_ms}",
        "exchange_time": event_at.isoformat(),
        "received_at": received_at.isoformat(),
        "price": 100000.0,
        "size": 0.01,
        "metadata": metadata,
    }


def test_wallet_flow_replay_orders_per_wallet_not_globally(tmp_path: Path) -> None:
    from crypto_collector.replay import replay_wallet_flow_run

    base_ms = int(START.timestamp() * 1000)
    run_dir = tmp_path / "20260817_000001"
    # Wallet B's catch-up fills are older than wallet A's live fills — globally
    # non-monotonic, but monotonic within each wallet: structurally clean.
    _write_clean_run(
        run_dir,
        [
            _clean_row(wallet=ADDRESS_A, event_ms=base_ms + 500_000),
            _clean_row(wallet=ADDRESS_A, event_ms=base_ms + 600_000),
            _clean_row(wallet=ADDRESS_B, event_ms=base_ms + 1_000),
            _clean_row(wallet=ADDRESS_B, event_ms=base_ms + 2_000),
        ],
    )
    summary = replay_wallet_flow_run(run_dir)
    assert summary.replayable is True
    assert summary.findings == []
    assert summary.mode == "wallet_flow_none_native"
    assert (run_dir / "metrics" / "replay_summary.json").exists()


def test_wallet_flow_replay_fails_within_wallet_regression_and_missing_wallet(
    tmp_path: Path,
) -> None:
    from crypto_collector.replay import replay_wallet_flow_run

    base_ms = int(START.timestamp() * 1000)
    regressed = tmp_path / "20260817_000002"
    _write_clean_run(
        regressed,
        [
            _clean_row(wallet=ADDRESS_A, event_ms=base_ms + 2_000),
            _clean_row(wallet=ADDRESS_A, event_ms=base_ms + 1_000),
        ],
    )
    summary = replay_wallet_flow_run(regressed)
    assert summary.replayable is False
    assert "non_monotonic_event_time" in summary.findings

    unattributed = tmp_path / "20260817_000003"
    _write_clean_run(unattributed, [_clean_row(wallet=None, event_ms=base_ms + 1_000)])
    summary = replay_wallet_flow_run(unattributed)
    assert summary.replayable is False
    assert "missing_wallet_metadata" in summary.findings


def test_wallet_flow_replay_clock_skew_gate(tmp_path: Path) -> None:
    from crypto_collector.replay import replay_wallet_flow_run

    base_ms = int(START.timestamp() * 1000)
    run_dir = tmp_path / "20260817_000004"
    # A fill refetched 7 days after the event: passes the lane default gate,
    # fails a 60s gate.
    _write_clean_run(
        run_dir,
        [
            _clean_row(
                wallet=ADDRESS_A,
                event_ms=base_ms + 1_000,
                received_ms=base_ms + 1_000 + 7 * 86_400_000,
            )
        ],
    )
    assert replay_wallet_flow_run(run_dir).replayable is True
    summary = replay_wallet_flow_run(run_dir, max_clock_skew_ms=60_000.0)
    assert summary.replayable is False
    assert "excessive_clock_skew" in summary.findings


def test_backfill_trades_replay_threads_wallet_flow_scorer(
    tmp_path: Path, monkeypatch
) -> None:
    args = _job_args(
        SimpleNamespace(
            job_type="backfill-trades-replay",
            args={
                "source_root": str(tmp_path),
                "wallet_flow": True,
                "max_clock_skew_ms": 123_000.0,
                "max_age_hours": 336,
                "min_age_hours": 0,  # the fixture run is named "now"
                "limit": 10,
                "format": "json",
            },
        )
    )
    assert args.wallet_flow is True
    assert args.max_clock_skew_ms == 123_000.0

    base_ms = int(START.timestamp() * 1000)
    run_dir = tmp_path / datetime.now(tz=UTC).strftime("%Y%m%d_%H%M%S")
    _write_clean_run(
        run_dir,
        [
            _clean_row(wallet=ADDRESS_A, event_ms=base_ms + 500_000),
            _clean_row(wallet=ADDRESS_B, event_ms=base_ms + 1_000),
        ],
    )
    cli.run_backfill_trades_replay(args)
    summary = json.loads(
        (run_dir / "metrics" / "replay_summary.json").read_text(encoding="utf-8")
    )
    # Per-wallet scorer verdict (the stream scorer would have failed this run
    # as globally non-monotonic), with the threaded skew gate recorded.
    assert summary["mode"] == "wallet_flow_none_native"
    assert summary["replayable"] is True


def _paging_poller(tmp_path, ledger, *, cap=3, history=False):
    cohort_path = tmp_path / "cohort.json"
    if not cohort_path.exists():
        _write_cohort(cohort_path)
    requests = []

    def fetch(request):
        requests.append(dict(request))
        if request["user"] != ADDRESS_A:
            return []
        return [dict(fill) for fill in ledger
                if request["startTime"] <= fill["time"] <= request["endTime"]][:cap]

    poller = HyperliquidWalletFlowPoller(
        cohort=load_wallet_flow_cohort(cohort_path),
        source_root=tmp_path / "source", state_path=tmp_path / "state.json",
        poll_history_path=tmp_path / "history.jsonl" if history else None,
        fetch=fetch, request_pause_seconds=0, response_cap=cap,
        clock=lambda: datetime(2026, 8, 9, 0, 10, tzinfo=UTC),
    )
    return poller, requests


def test_default_overlap_collects_dense_2000_row_page_without_stalling(tmp_path):
    base = int(START.timestamp() * 1000)
    ledger = [_fill(trade_id=i, timestamp_ms=base + i * 100) for i in range(2100)]
    poller, requests = _paging_poller(tmp_path, ledger, cap=2000)
    first, more = asyncio.run(poller.poll())
    second, more_second = asyncio.run(poller.poll())
    assert more is False and more_second is False  # no faster polling loop
    assert len(first) == 1999 and len(second) == 101
    assert {row["tid"] for row in first + second} == set(range(2100))
    starts = [r["startTime"] for r in requests if r["user"] == ADDRESS_A]
    assert starts == [base, base + 199900]
    assert poller.last_poll_complete is True
    assert poller.capped_response_count == 1
    assert poller.incomplete_poll_count == 1


def test_capped_boundary_keeps_all_tied_fills_and_resumes_overlap_from_tail_page(tmp_path):
    base = int(START.timestamp() * 1000)
    ledger = [_fill(trade_id=i, timestamp_ms=base + t)
              for i, t in enumerate([1000, 2000, 2000, 2000, 3000, 4000])]
    poller, requests = _paging_poller(tmp_path, ledger, cap=4)
    first, _ = asyncio.run(poller.poll())
    second, _ = asyncio.run(poller.poll())
    third, _ = asyncio.run(poller.poll())
    assert [x['tid'] for x in first] == [0]
    assert [x['tid'] for x in second] == [1, 2, 3]
    assert [x['tid'] for x in third] == [4, 5]
    assert ADDRESS_A not in poller.page_starts
    # A late overlapping fill must still be fetched after continuation completes.
    ledger.append(_fill(trade_id=99, timestamp_ms=base + 3500))
    ledger.sort(key=lambda x: (x['time'], x['tid']))
    later = []
    for _ in range(3):
        emitted, _ = asyncio.run(poller.poll())
        later.extend(emitted)
    assert [x['tid'] for x in later] == [99]
    starts = [r['startTime'] for r in requests if r['user'] == ADDRESS_A]
    # Overlap resumes from the page that ended the continuation (base + 3000),
    # not from highwater - overlap (= base), which would re-cap the consumed pages.
    assert starts[:4] == [base, base + 2000, base + 3000, base + 3000]
    assert poller.resume_floors[ADDRESS_A] == base + 3000


def test_finished_continuation_does_not_rewalk_consumed_dense_pages(tmp_path):
    # A burst denser than the cap, then a quiet wallet: without the resume floor
    # every ordinary poll re-entered at highwater - overlap, re-capped the first
    # page and oscillated capped/uncapped forever (duplicates += cap per poll).
    base = int(START.timestamp() * 1000)
    ledger = [_fill(trade_id=i, timestamp_ms=base + (i + 1) * 1000) for i in range(6)]
    poller, requests = _paging_poller(tmp_path, ledger, cap=4)
    first, _ = asyncio.run(poller.poll())
    second, _ = asyncio.run(poller.poll())
    assert [x['tid'] for x in first] == [0, 1, 2]
    assert [x['tid'] for x in second] == [3, 4, 5]
    dups_after_catch_up = poller.duplicate_count
    for _ in range(4):
        emitted, _ = asyncio.run(poller.poll())
        assert emitted == []
        assert poller.last_poll_complete is True
    assert poller.capped_response_count == 1
    assert poller.incomplete_poll_count == 1
    assert poller.duplicate_count == dups_after_catch_up + 4 * 3
    starts = [r['startTime'] for r in requests if r['user'] == ADDRESS_A]
    assert starts == [base, base + 4000] + [base + 4000] * 4
    # New activity is still picked up: the tail page is now exactly cap-sized
    # (4000..7000), so it is treated as capped and the new fill lands one
    # poll later from the inclusive boundary - never lost, never re-walked.
    ledger.append(_fill(trade_id=6, timestamp_ms=base + 7000))
    emitted = []
    for _ in range(2):
        rows, _ = asyncio.run(poller.poll())
        emitted.extend(rows)
    assert [x['tid'] for x in emitted] == [6]
    assert poller.resume_floors[ADDRESS_A] == base + 7000


def test_poll_history_write_failure_never_aborts_capture(tmp_path):
    base = int(START.timestamp() * 1000)
    ledger = [_fill(trade_id=i, timestamp_ms=base + (i + 1) * 1000) for i in range(2)]
    cohort_path = tmp_path / 'cohort.json'
    _write_cohort(cohort_path)
    blocker = tmp_path / 'not-a-dir'
    blocker.write_text('x', encoding='utf-8')
    poller = HyperliquidWalletFlowPoller(
        cohort=load_wallet_flow_cohort(cohort_path),
        source_root=tmp_path / 'source', state_path=tmp_path / 'state.json',
        poll_history_path=blocker / 'history.jsonl',
        fetch=lambda request: [dict(f) for f in ledger] if request['user'] == ADDRESS_A else [],
        request_pause_seconds=0, response_cap=2000,
        clock=lambda: datetime(2026, 8, 9, 0, 10, tzinfo=UTC),
    )
    emitted, _ = asyncio.run(poller.poll())
    assert [x['tid'] for x in emitted] == [0, 1]
    assert poller.poll_error_count == 0
    assert poller.poll_history_error_count == 1
    state = json.loads((tmp_path / 'state.json').read_text(encoding='utf-8'))
    assert state['poll_history_error_count'] == 1
    assert state['last_poll_history_error'].startswith(('FileExistsError', 'NotADirectoryError', 'FileNotFoundError'))


def test_non_target_dense_page_still_advances_to_target_fills(tmp_path):
    base = int(START.timestamp() * 1000)
    ledger = [_fill(trade_id=i, timestamp_ms=base + i * 1000,
                    coin='DOGE' if i < 3 else 'BTC') for i in range(1, 5)]
    poller, _ = _paging_poller(tmp_path, ledger)
    first, _ = asyncio.run(poller.poll())
    second, _ = asyncio.run(poller.poll())
    assert first == []
    assert [x['tid'] for x in second] == [3, 4]


def test_restart_ignores_prepared_cursor_and_recovers_undelivered_rows(tmp_path):
    base = int(START.timestamp() * 1000)
    ledger = [_fill(trade_id=i, timestamp_ms=base + i * 100) for i in range(2100)]
    poller, _ = _paging_poller(tmp_path, ledger, cap=2000)
    prepared, _ = asyncio.run(poller.poll())
    # Simulate the pipeline writing only a prefix before an interruption.
    durable = prepared[:100]
    normalizer = HyperliquidWalletFillNormalizer()
    received = datetime(2026, 8, 9, 0, 10, tzinfo=UTC)
    clean = [normalizer.normalize(RawMessage(source='hyperliquid', received_at=received,
                                             payload=x)) for x in durable]
    _write_clean_run(tmp_path / 'source' / '20260809_000001', [
        {'trade_id':x.trade_id,'metadata':x.metadata} for x in clean])
    restarted, requests = _paging_poller(tmp_path, ledger, cap=2000)
    assert restarted.highwater[ADDRESS_A] == base + 9900
    assert restarted.page_starts == {}
    recovered = []
    for _ in range(2):
        rows, _ = asyncio.run(restarted.poll())
        recovered.extend(rows)
    assert len(durable) + len(recovered) == 2100
    assert {x['tid'] for x in durable}.isdisjoint(x['tid'] for x in recovered)
    assert {x['tid'] for x in durable + recovered} == set(range(2100))
    assert requests[0]['startTime'] == base


def test_failed_continuation_preserves_cursor_and_records_each_attempt(tmp_path):
    base = int(START.timestamp() * 1000)
    ledger = [_fill(trade_id=i, timestamp_ms=base + i * 1000) for i in range(1, 5)]
    poller, _ = _paging_poller(tmp_path, ledger, history=True)
    first, _ = asyncio.run(poller.poll())
    real_fetch = poller.fetch

    def broken(request):
        if request['user'] == ADDRESS_A:
            raise RuntimeError('synthetic outage')
        return []

    poller.fetch = broken
    assert asyncio.run(poller.poll())[0] == []
    assert poller.page_starts[ADDRESS_A] == base + 3000
    poller.fetch = real_fetch
    recovered, _ = asyncio.run(poller.poll())
    assert [x['tid'] for x in first + recovered] == [1, 2, 3, 4]
    history = [json.loads(line) for line in (tmp_path/'history.jsonl').read_text(encoding='utf-8').splitlines()]
    assert len(history) == 3
    statuses = [x['per_wallet'][ADDRESS_A]['last_poll_status'] for x in history]
    assert statuses == ['capped', 'failed', 'response_uncapped']
    failed = history[1]['per_wallet'][ADDRESS_A]
    assert failed['last_response_capped'] is None  # never reuse prior response status
    assert failed['last_response_rows'] is None
    assert all(x['delivery_status'] == 'prepared_not_acknowledged' for x in history)
    assert all(x['historical_capture_complete'] is None for x in history)
    assert history[-1]['incomplete_poll_count'] == 2


def test_single_timestamp_cap_remains_visible_and_does_not_skip(tmp_path):
    base = int(START.timestamp() * 1000)
    ledger = [_fill(trade_id=i, timestamp_ms=base + 1000) for i in range(4)]
    poller, _ = _paging_poller(tmp_path, ledger, history=True)
    for _ in range(2):
        assert asyncio.run(poller.poll())[0] == []
    assert poller.highwater == {} and poller.page_starts == {}
    assert poller.capped_response_count == 2
    assert poller.incomplete_poll_count == 2
    assert poller.per_wallet[ADDRESS_A]['last_poll_status'] == 'unpageable_timestamp'


def test_segment_persists_poll_diagnostics_without_claiming_batch_delivery(tmp_path, monkeypatch):
    cohort_path = tmp_path/'cohort.json'
    _write_cohort(cohort_path)
    base = int(datetime.now(tz=UTC).timestamp() * 1000) - 2000

    def fake_poller(**kwargs):
        return HyperliquidWalletFlowPoller(**kwargs, fetch=lambda request: [
            _fill(trade_id=1, timestamp_ms=base),
            _fill(trade_id=2, timestamp_ms=base + 1000),
        ] if request['user'] == ADDRESS_A and request['type'] == 'userFillsByTime' else [])

    monkeypatch.setattr(cli, 'HyperliquidWalletFlowPoller', fake_poller)
    result = asyncio.run(cli.collect_hyperliquid_wallet_flow_segment(SimpleNamespace(
        cohort_path=cohort_path, output_root=tmp_path/'raw', count=1,
        request_pause_seconds=0, poll_interval_seconds=0,
        normalized_parquet=False, jsonl_fsync=False,
    )))
    run = Path(result['run_path'])
    history = [json.loads(x) for x in (run/'metrics/wallet_poll_history.jsonl').read_text(encoding='utf-8').splitlines()]
    summary = [json.loads(x) for x in (run/'metrics/summary.jsonl').read_text(encoding='utf-8').splitlines()]
    assert len(history) == 1
    assert history[0]['emitted_count'] == 2
    assert history[0]['delivery_status'] == 'prepared_not_acknowledged'
    assert result['raw_messages'] == 1 and result['clean_events'] == 1
    assert summary[-1]['last_poll_complete'] is True
    assert summary[-1]['capped_response_count'] == 0


# --- TWAP slice fills (2026-10-06) -------------------------------------------
# userFillsByTime never returns TWAP slice fills; only userTwapSliceFills does
# (most recent 2000, no time window). The 09-14 and 09-15..09-19 "silent
# per-wallet stalls" were TWAP-executed BTC/ETH fills.


def _twap_item(fill: dict, twap_id: int = 77) -> dict:
    inner = dict(fill)
    inner["hash"] = "0x" + "0" * 64
    inner["twapId"] = None
    return {"fill": inner, "twapId": twap_id}


def _twap_poller(tmp_path, ledger, twap_ledger, *, every=1, now_ms=None):
    cohort_path = tmp_path / "cohort.json"
    if not cohort_path.exists():
        _write_cohort(cohort_path)
    requests = []

    def fetch(request):
        requests.append(dict(request))
        if request["user"] != ADDRESS_A:
            return []
        if request["type"] == "userTwapSliceFills":
            return [_twap_item(f) for f in twap_ledger][-2000:]
        return [dict(f) for f in ledger
                if request["startTime"] <= f["time"] <= request["endTime"]]

    clock_ms = now_ms if now_ms is not None else int(START.timestamp() * 1000) + 600_000
    # An old hot run puts the TWAP dedup horizon well before START.
    (tmp_path / "source" / "20260801_000000").mkdir(parents=True, exist_ok=True)
    poller = HyperliquidWalletFlowPoller(
        cohort=load_wallet_flow_cohort(cohort_path),
        source_root=tmp_path / "source", state_path=tmp_path / "state.json",
        fetch=fetch, request_pause_seconds=0, response_cap=2000,
        twap_every_polls=every,
        clock=lambda: datetime.fromtimestamp(clock_ms / 1000, tz=UTC),
    )
    return poller, requests


def test_twap_slice_fills_are_collected_and_marked(tmp_path):
    base = int(START.timestamp() * 1000)
    ledger = [_fill(trade_id=1, timestamp_ms=base + 1_000)]
    twap = [
        _fill(trade_id=10, timestamp_ms=base + 2_000),
        _fill(trade_id=11, timestamp_ms=base + 3_000, coin="DOGE"),  # non-target
    ]
    poller, requests = _twap_poller(tmp_path, ledger, twap)
    first, _ = asyncio.run(poller.poll())
    assert [x["tid"] for x in first] == [1, 10]
    twap_row = first[1]
    assert twap_row["_fill_endpoint"] == "userTwapSliceFills"
    assert twap_row["twapId"] == 77  # lifted from the wrapper
    event = HyperliquidWalletFillNormalizer().normalize(
        RawMessage(source="hyperliquid", received_at=START, payload=twap_row)
    )
    assert event.raw_type == "userTwapSliceFills"
    assert event.metadata["twap_id"] == 77
    regular = HyperliquidWalletFillNormalizer().normalize(
        RawMessage(source="hyperliquid", received_at=START, payload=first[0])
    )
    assert regular.raw_type == "userFillsByTime"
    # The TWAP fill never moves the userFillsByTime cursor.
    assert poller.highwater[ADDRESS_A] == base + 1_000
    second, _ = asyncio.run(poller.poll())
    assert second == []  # deduplicated on the next sweep
    state = json.loads((tmp_path / "state.json").read_text(encoding="utf-8"))
    assert state["twap_emitted_count"] == 1
    assert state["per_wallet"][ADDRESS_A]["last_twap_status"] == "ok"
    assert {r["type"] for r in requests} == {"userFillsByTime", "userTwapSliceFills"}


def test_twap_cadence_and_off_when_zero(tmp_path):
    poller, requests = _twap_poller(tmp_path, [], [], every=3)
    for _ in range(6):
        asyncio.run(poller.poll())
    twap_requests = [r for r in requests if r["type"] == "userTwapSliceFills"]
    assert len(twap_requests) == 2 * 2  # polls 0 and 3, both wallets
    off_dir = tmp_path / "off"
    off_dir.mkdir()
    off, off_requests = _twap_poller(off_dir, [], [], every=0)
    asyncio.run(off.poll())
    assert all(r["type"] == "userFillsByTime" for r in off_requests)


def test_twap_failure_is_isolated_and_marks_poll_incomplete(tmp_path):
    base = int(START.timestamp() * 1000)
    poller, _ = _twap_poller(tmp_path, [_fill(trade_id=1, timestamp_ms=base + 1_000)], [])
    real = poller.fetch

    def broken(request):
        if request["type"] == "userTwapSliceFills":
            raise RuntimeError("twap outage")
        return real(request)

    poller.fetch = broken
    emitted, _ = asyncio.run(poller.poll())
    assert [x["tid"] for x in emitted] == [1]
    assert poller.last_poll_complete is False
    assert poller.twap_error_count == 2
    assert poller.poll_error_count == 0
    wallet_state = poller.per_wallet[ADDRESS_A]
    assert wallet_state["last_twap_status"] == "failed"
    assert wallet_state["last_poll_status"] == "response_uncapped"


def test_restart_scan_ignores_twap_rows_for_highwater(tmp_path):
    base = int(START.timestamp() * 1000)
    rows = [
        {"trade_id": f"{ADDRESS_A}:1", "raw_type": "userFillsByTime",
         "metadata": {"wallet": ADDRESS_A, "hyperliquid_timestamp_ms": base + 1_000}},
        {"trade_id": f"{ADDRESS_A}:2", "raw_type": "userTwapSliceFills",
         "metadata": {"wallet": ADDRESS_A, "hyperliquid_timestamp_ms": base + 9_000}},
    ]
    _write_clean_run(tmp_path / "source" / "20260809_000001", rows)
    seen, highwater = scan_durable_wallet_fills(tmp_path / "source", prospective_start_at=START)
    assert seen == {f"{ADDRESS_A}:1", f"{ADDRESS_A}:2"}
    assert highwater[ADDRESS_A] == base + 1_000


def _durable(tmp_path, run_name, payloads):
    normalizer = HyperliquidWalletFillNormalizer()
    clean = [normalizer.normalize(RawMessage(source="hyperliquid", received_at=START, payload=x))
             for x in payloads]
    _write_clean_run(tmp_path / "source" / run_name, [
        {"trade_id": e.trade_id, "raw_type": e.raw_type, "metadata": e.metadata,
         "exchange_time": e.exchange_time.isoformat(), "received_at": START.isoformat(),
         "price": e.price, "size": e.size, "source": "hyperliquid", "product": e.product}
        for e in clean])
    return tmp_path / "source" / run_name


def test_twap_slices_older_than_regular_fills_are_still_emitted(tmp_path):
    # The review scenario: regular fills run ahead of the 5-poll TWAP cadence.
    # Slices are their own stream, so they are emitted, not deferred.
    base = int(START.timestamp() * 1000)
    ledger = [_fill(trade_id=1, timestamp_ms=base + 9_000)]
    twap: list[dict] = []
    poller, _ = _twap_poller(tmp_path, ledger, twap, every=2)
    first, _ = asyncio.run(poller.poll())
    assert [x["tid"] for x in first] == [1]
    twap.append(_fill(trade_id=20, timestamp_ms=base + 4_000))
    assert asyncio.run(poller.poll())[0] == []  # not a TWAP poll
    third, _ = asyncio.run(poller.poll())
    assert [x["tid"] for x in third] == [20]
    assert poller.twap_deferred_count == 0
    assert poller.last_poll_complete is True
    run = _durable(tmp_path, "20260809_000001", first + third)
    summary = replay_wallet_flow_run(run, write_summary=False)
    assert summary.replayable is True, summary.findings


def test_replay_orders_twap_stream_separately_but_still_within_it(tmp_path):
    base = int(START.timestamp() * 1000)
    poller, _ = _twap_poller(tmp_path, [], [])

    def row(tid, ms, endpoint=None):
        wallet = poller.cohort.wallets[0]
        return poller._build_payload(wallet, _fill(trade_id=tid, timestamp_ms=ms),
                                     f"{ADDRESS_A}:{tid}", endpoint)

    ok = _durable(tmp_path, "ok_run", [
        row(1, base + 9_000), row(2, base + 4_000, "userTwapSliceFills"),
        row(3, base + 5_000, "userTwapSliceFills"), row(4, base + 9_500)])
    assert replay_wallet_flow_run(ok, write_summary=False).replayable is True
    bad = _durable(tmp_path, "bad_run", [
        row(5, base + 5_000, "userTwapSliceFills"), row(6, base + 4_000, "userTwapSliceFills")])
    verdict = replay_wallet_flow_run(bad, write_summary=False)
    assert verdict.replayable is False
    assert "non_monotonic_event_time" in verdict.findings


def test_late_twap_slice_is_deferred_once_and_emitted_next_run(tmp_path):
    base = int(START.timestamp() * 1000)
    twap = [_fill(trade_id=10, timestamp_ms=base + 5_000)]
    poller, _ = _twap_poller(tmp_path, [], twap)
    first, _ = asyncio.run(poller.poll())
    assert [x["tid"] for x in first] == [10]
    # A slice older than this run's newest emitted slice becomes visible late.
    twap.insert(0, _fill(trade_id=20, timestamp_ms=base + 4_000))
    for _ in range(3):
        assert asyncio.run(poller.poll())[0] == []
    assert poller.twap_deferred_count == 1  # distinct, not per re-check
    assert poller.per_wallet[ADDRESS_A]["last_twap_status"] == "deferred_to_next_run"
    assert poller.last_poll_complete is False
    _durable(tmp_path, "20260809_000001", first)
    next_run, _ = _twap_poller(tmp_path, [], twap)
    second, _ = asyncio.run(next_run.poll())
    assert [x["tid"] for x in second] == [20]
    assert next_run.last_poll_complete is True


def test_twap_rereads_do_not_inflate_fills_duplicate_count(tmp_path):
    base = int(START.timestamp() * 1000)
    twap = [_fill(trade_id=i, timestamp_ms=base + i * 1_000) for i in range(1, 4)]
    poller, _ = _twap_poller(tmp_path, [], twap)
    for _ in range(3):
        asyncio.run(poller.poll())
    assert poller.twap_emitted_count == 3
    assert poller.twap_duplicate_count == 6
    assert poller.duplicate_count == 0


def test_twap_failure_keeps_later_non_twap_polls_incomplete(tmp_path):
    poller, _ = _twap_poller(tmp_path, [], [], every=3)
    real = poller.fetch

    def broken(request):
        if request["type"] == "userTwapSliceFills":
            raise RuntimeError("twap outage")
        return real(request)

    poller.fetch = broken
    asyncio.run(poller.poll())
    poller.fetch = real
    asyncio.run(poller.poll())  # no TWAP read on this poll
    assert poller.last_poll_complete is False
    asyncio.run(poller.poll())
    asyncio.run(poller.poll())  # clean TWAP read
    assert poller.last_poll_complete is True


def test_twap_window_gap_is_flagged_in_run_and_after_restart(tmp_path):
    base = int(START.timestamp() * 1000)
    twap = [_fill(trade_id=i, timestamp_ms=base + i * 10, coin="DOGE") for i in range(2000)]
    poller, _ = _twap_poller(tmp_path, [], twap)
    asyncio.run(poller.poll())
    assert poller.twap_window_gap_count == 0  # first look cannot prove a gap
    twap[:] = [_fill(trade_id=5000 + i, timestamp_ms=base + 100_000 + i, coin="DOGE")
               for i in range(2000)]
    asyncio.run(poller.poll())
    assert poller.twap_window_gap_count == 1
    assert poller.last_poll_complete is False
    assert poller.per_wallet[ADDRESS_A]["last_twap_status"] == "window_gap"
    # Restart: the previous run's state file carries the newest-seen mark
    # (all coins), so a window that moved on while down is still a gap...
    twap[:] = [_fill(trade_id=9000 + i, timestamp_ms=base + 200_000 + i, coin="DOGE")
               for i in range(2000)]
    restarted, _ = _twap_poller(tmp_path, [], twap)
    asyncio.run(restarted.poll())
    assert restarted.twap_window_gap_count == 1
    # ...while an alt-coin window that still overlaps after a restart is not.
    again, _ = _twap_poller(tmp_path, [], twap)
    asyncio.run(again.poll())
    assert again.twap_window_gap_count == 0
    assert again.last_poll_complete is True


def test_twap_dedup_horizon_follows_oldest_hot_run(tmp_path):
    from crypto_collector.collectors.hyperliquid_wallet_flow import _twap_dedup_horizon_ms

    now = datetime(2026, 8, 20, tzinfo=UTC)
    empty = tmp_path / "empty"
    assert _twap_dedup_horizon_ms(empty, lambda: now) == int(now.timestamp() * 1000)
    hot = tmp_path / "hot"
    for name in ("20260810_120000", "20260809_000500", "not-a-run"):
        (hot / name).mkdir(parents=True)
    oldest = int(datetime(2026, 8, 9, 0, 5, tzinfo=UTC).timestamp() * 1000)
    assert _twap_dedup_horizon_ms(hot, lambda: now) == oldest + 6 * 3_600_000


def test_twap_slice_beyond_dedup_horizon_is_never_emitted(tmp_path):
    base = int(START.timestamp() * 1000)
    twap = [_fill(trade_id=1, timestamp_ms=base + 60_000),
            _fill(trade_id=2, timestamp_ms=base + 7 * 3_600_000)]
    poller, _ = _twap_poller(tmp_path, [], twap, now_ms=base + 8 * 3_600_000)
    poller.twap_dedup_horizon_ms = base + 6 * 3_600_000
    emitted, _ = asyncio.run(poller.poll())
    assert [x["tid"] for x in emitted] == [2]
    assert poller.twap_beyond_horizon_count == 1


def test_twap_unparseable_response_is_not_silent(tmp_path):
    poller, _ = _twap_poller(tmp_path, [], [])
    poller.fetch = lambda request: ([{"coin": "BTC", "time": 1}]
                                    if request["type"] == "userTwapSliceFills" else [])
    asyncio.run(poller.poll())
    assert poller.per_wallet[ADDRESS_A]["last_twap_status"] == "unparseable_response"
    assert poller.last_poll_complete is False


# --- Durable high-water across cold offload (found 2026-12-18) -----------------
# A wallet whose newest rows were all offloaded to the cold tier had no hot
# high-water and restarted at prospective_start_at, re-emitting every older fill.

FLOOR_MS = int(START.timestamp() * 1000)
OVERLAP_MS = 300_000
HW_MS = FLOOR_MS + 1_000_000
LEDGER_A = (
    [_fill(trade_id=i, timestamp_ms=FLOOR_MS + i * 10_000) for i in range(5)]
    + [_fill(trade_id=5, timestamp_ms=HW_MS)]
    + [_fill(trade_id=6, timestamp_ms=HW_MS + 100_000),
       _fill(trade_id=7, timestamp_ms=HW_MS + 200_000)]
)
NOW = datetime.fromtimestamp((FLOOR_MS + 2_000_000) / 1000, tz=UTC)


def _reemit_poller(tmp_path, ledger=LEDGER_A):
    cohort_path = tmp_path / "cohort.json"
    if not cohort_path.exists():
        _write_cohort(cohort_path)
    requests = []

    def fetch(request):
        requests.append(dict(request))
        if request["user"] != ADDRESS_A:
            return []
        return [dict(fill) for fill in ledger
                if request["startTime"] <= fill["time"] <= request["endTime"]]

    poller = HyperliquidWalletFlowPoller(
        cohort=load_wallet_flow_cohort(cohort_path),
        source_root=tmp_path / "source", state_path=tmp_path / "state.json",
        fetch=fetch, request_pause_seconds=0, clock=lambda: NOW,
    )
    return poller, requests


def _wallet_payloads(fills):
    return [dict(fill, _wallet=ADDRESS_A, _trade_key=f"{ADDRESS_A}:{fill['tid']}")
            for fill in fills]


def _finished_run(tmp_path, run_name, fills, *, replayable=True):
    run_dir = _durable(tmp_path, run_name, _wallet_payloads(fills))
    (run_dir / "metrics").mkdir()
    (run_dir / "metrics" / "replay_summary.json").write_text(
        json.dumps({"replayable": replayable}), encoding="utf-8")
    return run_dir


def _offload(run_dir):
    # Test-only stand-in for the cold offloader: the run leaves the hot root.
    import shutil

    shutil.rmtree(run_dir)


def _start_ms(requests, address):
    return next(r["startTime"] for r in requests
                if r["user"] == address and r["type"] == "userFillsByTime")


def test_wallet_whose_rows_are_all_cold_resumes_from_persisted_highwater(tmp_path):
    run = _finished_run(tmp_path, "20260809_000100", LEDGER_A[:6])
    first, _ = _reemit_poller(tmp_path)
    assert first.per_wallet[ADDRESS_A]["startup_highwater_source"] == "hot_scan"
    asyncio.run(first.poll())
    state = json.loads((tmp_path / "state.json").read_text(encoding="utf-8"))
    assert state["per_wallet"][ADDRESS_A]["durable_highwater_timestamp_ms"] == HW_MS
    _offload(run)  # every row of wallet A is now in the cold tier only

    restarted, requests = _reemit_poller(tmp_path)
    assert restarted.durable_state_status == "restored"
    assert restarted.per_wallet[ADDRESS_A]["startup_highwater_source"] == "durable_state"
    rows, _ = asyncio.run(restarted.poll())
    assert _start_ms(requests, ADDRESS_A) == HW_MS - OVERLAP_MS
    # No fill older than the persisted high-water is re-emitted, and the
    # boundary fill itself is suppressed by the persisted boundary fills.
    assert [row["tid"] for row in rows] == [6, 7]  # 5 is a persisted boundary fill
    assert min(row["time"] for row in rows) > HW_MS
    # A wallet with no durable high-water (e.g. newly added) still starts at the floor.
    assert _start_ms(requests, ADDRESS_B) == FLOOR_MS
    assert restarted.per_wallet[ADDRESS_B]["startup_highwater_source"] == "floor"
    # The persisted value survives into the next state file.
    state = json.loads((tmp_path / "state.json").read_text(encoding="utf-8"))
    assert state["durable_state_status"] == "restored"
    assert state["per_wallet"][ADDRESS_A]["durable_highwater_timestamp_ms"] == HW_MS


def test_persisted_highwater_wins_over_older_hot_rows(tmp_path):
    cold = _finished_run(tmp_path, "20260809_000100", LEDGER_A[:6])
    asyncio.run(_reemit_poller(tmp_path)[0].poll())
    _offload(cold)
    _finished_run(tmp_path, "20260809_003100", LEDGER_A[:2])  # older copies stay hot
    restarted, requests = _reemit_poller(tmp_path)
    assert restarted.per_wallet[ADDRESS_A]["startup_highwater_source"] == "durable_state"
    asyncio.run(restarted.poll())
    assert _start_ms(requests, ADDRESS_A) == HW_MS - OVERLAP_MS


def test_missing_state_file_falls_back_to_hot_scan_and_logs(tmp_path, caplog):
    import logging

    with caplog.at_level(logging.WARNING,
                         logger="crypto_collector.collectors.hyperliquid_wallet_flow"):
        poller, requests = _reemit_poller(tmp_path)
    assert poller.durable_state_status == "missing"
    assert any("not restored (missing)" in message for message in caplog.messages)
    rows, _ = asyncio.run(poller.poll())
    assert _start_ms(requests, ADDRESS_A) == FLOOR_MS
    assert [row["tid"] for row in rows] == list(range(8))


def _write_state(tmp_path, wallet_state, *, prospective=None):
    (tmp_path / "state.json").write_text(json.dumps({
        "prospective_start_at": prospective or START.isoformat(),
        "per_wallet": {ADDRESS_A: wallet_state},
    }), encoding="utf-8")


def test_corrupt_or_untrusted_state_falls_back_to_floor(tmp_path):
    cases = {
        "corrupt": lambda: (tmp_path / "state.json").write_text("{not json", encoding="utf-8"),
        "prospective_start_mismatch": lambda: _write_state(
            tmp_path, {"durable_highwater_timestamp_ms": HW_MS},
            prospective="2026-09-01T00:00:00+00:00"),
        # The prepared in-memory high-water is never trusted as a cursor.
        "no_durable_fields": lambda: _write_state(tmp_path, {"highwater_timestamp_ms": HW_MS}),
        "restored_with_invalid_values": lambda: _write_state(
            tmp_path, {"durable_highwater_timestamp_ms": int(NOW.timestamp() * 1000) + 3_600_000}),
    }
    for expected, write in cases.items():
        write()
        poller, requests = _reemit_poller(tmp_path)
        assert poller.durable_state_status == expected
        assert ADDRESS_A not in poller.highwater
        asyncio.run(poller.poll())
        assert _start_ms(requests, ADDRESS_A) == FLOOR_MS, expected
    for bad in ("1000", True, FLOOR_MS - 1, [HW_MS]):
        _write_state(tmp_path, {"durable_highwater_timestamp_ms": bad})
        poller, _ = _reemit_poller(tmp_path)
        assert poller.durable_state_status == "restored_with_invalid_values", bad
        assert ADDRESS_A not in poller.highwater


def test_unfinished_or_non_replayable_runs_never_set_the_durable_highwater(tmp_path):
    _finished_run(tmp_path, "20260809_000100", LEDGER_A[:6], replayable=False)
    # Crashed run: rows on disk, no replay summary.
    _durable(tmp_path, "20260809_003100", _wallet_payloads(LEDGER_A[6:]))
    poller, _ = _reemit_poller(tmp_path)
    # Hot rows still dedup and drive this run's cursor ...
    assert poller.highwater[ADDRESS_A] == HW_MS + 200_000
    # ... but nothing is persisted that a later offload could hide.
    assert poller.durable_highwater == {}
    asyncio.run(poller.poll())
    state = json.loads((tmp_path / "state.json").read_text(encoding="utf-8"))
    assert state["per_wallet"][ADDRESS_A]["durable_highwater_timestamp_ms"] is None


def test_prepared_capped_pages_never_advance_the_durable_highwater(tmp_path):
    # Crash mid-page: the poller advanced its in-memory cursor through capped pages
    # and wrote the state file, but the pipeline never wrote the prepared rows.
    ledger = [_fill(trade_id=i, timestamp_ms=FLOOR_MS + i * 100) for i in range(10)]
    poller, _ = _paging_poller(tmp_path, ledger, cap=3)
    asyncio.run(poller.poll())
    asyncio.run(poller.poll())
    assert poller.highwater[ADDRESS_A] > FLOOR_MS
    state = json.loads((tmp_path / "state.json").read_text(encoding="utf-8"))
    assert state["per_wallet"][ADDRESS_A]["highwater_timestamp_ms"] > FLOOR_MS
    assert state["per_wallet"][ADDRESS_A]["durable_highwater_timestamp_ms"] is None
    restarted, requests = _paging_poller(tmp_path, ledger, cap=3)
    assert restarted.durable_state_status == "restored"
    asyncio.run(restarted.poll())
    assert requests[0]["startTime"] == FLOOR_MS


def test_finished_run_records_only_written_rows_so_next_offload_is_safe(tmp_path):
    poller, _ = _reemit_poller(tmp_path)
    prepared, _ = asyncio.run(poller.poll())
    assert [row["tid"] for row in prepared] == list(range(8))
    # The pipeline wrote only a prefix (tids 0..5) before the segment ended.
    run = _finished_run(tmp_path, "20260809_000100", LEDGER_A[:6])
    assert poller.record_finished_run(run) is True
    state = json.loads((tmp_path / "state.json").read_text(encoding="utf-8"))
    assert state["per_wallet"][ADDRESS_A]["durable_highwater_timestamp_ms"] == HW_MS
    assert state["durable_recorded_run"] == "20260809_000100"
    _offload(run)  # the lane is down longer than the offload age
    restarted, requests = _reemit_poller(tmp_path)
    rows, _ = asyncio.run(restarted.poll())
    assert _start_ms(requests, ADDRESS_A) == HW_MS - OVERLAP_MS
    assert [row["tid"] for row in rows] == [6, 7]  # 6, 7 were never written; 5 is a boundary fill


def test_non_replayable_finished_run_is_not_recorded(tmp_path):
    poller, _ = _reemit_poller(tmp_path)
    asyncio.run(poller.poll())
    run = _finished_run(tmp_path, "20260809_000100", LEDGER_A[:6], replayable=False)
    assert poller.record_finished_run(run) is False
    state = json.loads((tmp_path / "state.json").read_text(encoding="utf-8"))
    assert state["per_wallet"][ADDRESS_A]["durable_highwater_timestamp_ms"] is None


def test_segment_records_durable_highwater_of_written_rows_only(tmp_path, monkeypatch):
    cohort_path = tmp_path / "cohort.json"
    _write_cohort(cohort_path)
    base = int(datetime.now(tz=UTC).timestamp() * 1000) - 2000

    def fake_poller(**kwargs):
        return HyperliquidWalletFlowPoller(**kwargs, fetch=lambda request: [
            _fill(trade_id=1, timestamp_ms=base),
            _fill(trade_id=2, timestamp_ms=base + 1000),
        ] if request["user"] == ADDRESS_A and request["type"] == "userFillsByTime" else [])

    monkeypatch.setattr(cli, "HyperliquidWalletFlowPoller", fake_poller)
    for fsync, expected in ((False, False), (True, True)):
        output_root = tmp_path / f"raw-{fsync}"
        result = asyncio.run(cli.collect_hyperliquid_wallet_flow_segment(SimpleNamespace(
            cohort_path=cohort_path, output_root=output_root, count=1,
            request_pause_seconds=0, poll_interval_seconds=0,
            normalized_parquet=False, jsonl_fsync=fsync,
        )))
        assert result["replayable"] is True
        run = Path(result["run_path"])
        summary = [json.loads(x) for x in
                   (run / "metrics/summary.jsonl").read_text(encoding="utf-8").splitlines()]
        assert summary[-1]["durable_highwater_recorded"] is expected
        state = json.loads((output_root / "hyperliquid_wallet_flow" / "_collector_state.json")
                           .read_text(encoding="utf-8"))
        # count=1: only the first prepared fill was written, so the persisted
        # high-water stops there, not at the prepared base + 1000.
        assert state["per_wallet"][ADDRESS_A]["durable_highwater_timestamp_ms"] == (
            base if expected else None)


# --- Boundary fills inside the overlap survive offload (found 2026-12-21) --------
# After #114 the cursor resumed at durable - overlap, but the fills inside that
# overlap window that only lived in cold runs were emitted again once per offload
# cycle (1,808 of 9,864 rows in the first day after #114; 1,723 of them one dense
# burst). The durable boundary fills persisted with the high-water close that gap.

BURST = [_fill(trade_id=20, timestamp_ms=HW_MS - 250_000),
         _fill(trade_id=21, timestamp_ms=HW_MS - 100_000)]
LEDGER_BURST = LEDGER_A[:5] + BURST + LEDGER_A[5:]  # tids 0-4, 20, 21, 5, 6, 7
WRITTEN_BURST = LEDGER_BURST[:8]  # everything up to and including HW_MS


def _tids(rows):
    return [row["tid"] for row in rows]


def _state(tmp_path):
    return json.loads((tmp_path / "state.json").read_text(encoding="utf-8"))


def test_overlap_fills_are_not_reemitted_after_offload(tmp_path):
    run = _finished_run(tmp_path, "20260809_000100", WRITTEN_BURST)
    first, _ = _reemit_poller(tmp_path, LEDGER_BURST)
    asyncio.run(first.poll())
    boundary = _state(tmp_path)["durable_boundary_fills"][ADDRESS_A]
    # Only the fills inside [durable - overlap, durable] are kept, by trade id.
    assert boundary == {"20": HW_MS - 250_000, "21": HW_MS - 100_000, "5": HW_MS}
    assert first.per_wallet[ADDRESS_A]["durable_boundary_fill_count"] == 3
    assert first.per_wallet[ADDRESS_A]["durable_boundary_truncated"] is False
    _offload(run)  # the hot dedup set no longer holds the overlap fills

    restarted, requests = _reemit_poller(tmp_path, LEDGER_BURST)
    assert restarted.durable_boundary_status == "restored"
    rows, _ = asyncio.run(restarted.poll())
    assert _start_ms(requests, ADDRESS_A) == HW_MS - OVERLAP_MS  # late fills still covered
    assert _tids(rows) == [6, 7]  # main re-emitted 20, 21 and 5 here


def test_boundary_cycle_repeats_without_reemission(tmp_path):
    first_run = _finished_run(tmp_path, "20260809_000100", WRITTEN_BURST)
    asyncio.run(_reemit_poller(tmp_path, LEDGER_BURST)[0].poll())
    _offload(first_run)
    second, _ = _reemit_poller(tmp_path, LEDGER_BURST)
    assert _tids(asyncio.run(second.poll())[0]) == [6, 7]
    second_run = _finished_run(tmp_path, "20260809_003100", LEDGER_BURST[8:])
    assert second.record_finished_run(second_run) is True
    _offload(second_run)
    third, _ = _reemit_poller(tmp_path, LEDGER_BURST)
    assert third.per_wallet[ADDRESS_A]["startup_highwater_source"] == "durable_state"
    assert _tids(asyncio.run(third.poll())[0]) == []
    # The window moved with the durable high-water to [HW - 100 s, HW + 200 s]:
    # 20 fell out, 21 sits on the inclusive lower edge.
    assert set(_state(tmp_path)["durable_boundary_fills"][ADDRESS_A]) == {"21", "5", "6", "7"}


def test_late_fill_inside_overlap_is_emitted_exactly_once(tmp_path):
    run = _finished_run(tmp_path, "20260809_000100", WRITTEN_BURST)
    asyncio.run(_reemit_poller(tmp_path, LEDGER_BURST)[0].poll())
    _offload(run)
    late = _fill(trade_id=30, timestamp_ms=HW_MS - 50_000)  # appears only now
    ledger = sorted(LEDGER_BURST + [late], key=lambda fill: fill["time"])
    poller, _ = _reemit_poller(tmp_path, ledger)
    rows, _ = asyncio.run(poller.poll())
    assert _tids(rows) == [30, 6, 7]
    assert _tids(asyncio.run(poller.poll())[0]) == []
    late_run = _finished_run(tmp_path, "20260809_003100", [late])
    # The late fill does not move the durable high-water, so the call reports no
    # high-water advance (False, as on main), but the fill must still be recorded
    # in the boundary (main lost it on offload) under its own state-file name.
    recorded_before = _state(tmp_path).get("durable_recorded_run")
    assert poller.record_finished_run(late_run) is False
    state = _state(tmp_path)
    assert state["durable_boundary_fills"][ADDRESS_A]["30"] == HW_MS - 50_000
    assert state["durable_boundary_recorded_run"] == "20260809_003100"
    assert state.get("durable_recorded_run") == recorded_before  # no high-water record claimed
    _offload(late_run)
    again, _ = _reemit_poller(tmp_path, ledger)
    assert 30 not in _tids(asyncio.run(again.poll())[0])


def test_capped_non_target_page_does_not_lag_or_reemit_durable_boundary(tmp_path):
    # Live case: the in-memory high-water is a capped-page boundary over non-target
    # coins, far ahead of the newest target fill. The durable value stays at the
    # newest written target fill (no lag: nothing newer was written) and its
    # overlap fills are not re-emitted after offload.
    newest = FLOOR_MS + 200_000  # the paging poller's clock is FLOOR + 600 s
    target = [_fill(trade_id=1, timestamp_ms=newest - 10_000), _fill(trade_id=2, timestamp_ms=newest)]
    other = [_fill(trade_id=100 + i, timestamp_ms=newest + 1_000 * (i + 1), coin="DOGE")
             for i in range(6)]
    ledger = target + other
    run = _finished_run(tmp_path, "20260809_000100", target)
    poller, _ = _paging_poller(tmp_path, ledger, cap=3)
    for _ in range(4):
        asyncio.run(poller.poll())
    assert poller.highwater[ADDRESS_A] > newest
    assert _state(tmp_path)["per_wallet"][ADDRESS_A]["durable_highwater_timestamp_ms"] == newest
    _offload(run)
    restarted, _ = _paging_poller(tmp_path, ledger, cap=3)
    emitted = []
    for _ in range(4):
        emitted += asyncio.run(restarted.poll())[0]
    assert emitted == []


def test_old_format_state_without_boundary_keeps_pr114_behaviour(tmp_path):
    _write_state(tmp_path, {"durable_highwater_timestamp_ms": HW_MS})
    poller, requests = _reemit_poller(tmp_path, LEDGER_BURST)
    assert poller.durable_state_status == "restored"
    assert poller.durable_boundary_status == "missing"
    rows, _ = asyncio.run(poller.poll())
    assert _start_ms(requests, ADDRESS_A) == HW_MS - OVERLAP_MS
    assert _tids(rows) == [20, 21, 5, 6, 7]  # at-least-once, never older


def test_corrupt_boundary_degrades_to_reemission_never_to_skips(tmp_path):
    def write(boundary, durable=HW_MS):
        (tmp_path / "state.json").write_text(json.dumps({
            "prospective_start_at": START.isoformat(),
            "per_wallet": {ADDRESS_A: {"durable_highwater_timestamp_ms": durable}},
            "durable_boundary_fills": boundary,
        }), encoding="utf-8")

    write(["20"])
    poller, _ = _reemit_poller(tmp_path, LEDGER_BURST)
    assert poller.durable_boundary_status == "corrupt"
    assert _tids(asyncio.run(poller.poll())[0]) == [20, 21, 5, 6, 7]

    # Bad entries are dropped one by one: a stamp above the durable value, a bool,
    # a string stamp, an empty id, a non-dict wallet entry, an unknown wallet.
    write({ADDRESS_A: {"20": HW_MS - 250_000, "21": HW_MS + 1, "5": True, "6": "1", "": HW_MS},
           ADDRESS_B: [1], "0x" + "3" * 40: {"9": HW_MS}})
    poller, _ = _reemit_poller(tmp_path, LEDGER_BURST)
    assert poller.durable_boundary_status == "restored_with_invalid_values"
    assert _tids(asyncio.run(poller.poll())[0]) == [21, 5, 6, 7]

    # A wallet that left the cohort is ignored without calling the file corrupt.
    write({ADDRESS_A: {"20": HW_MS - 250_000}, "0x" + "3" * 40: {"9": HW_MS}})
    poller, _ = _reemit_poller(tmp_path, LEDGER_BURST)
    assert poller.durable_boundary_status == "restored"
    assert _tids(asyncio.run(poller.poll())[0]) == [21, 5, 6, 7]

    # No trusted durable value for the wallet: its boundary is ignored as well.
    write({ADDRESS_A: {"20": HW_MS - 250_000}}, durable=int(NOW.timestamp() * 1000) + 3_600_000)
    poller, requests = _reemit_poller(tmp_path, LEDGER_BURST)
    assert f"{ADDRESS_A}:20" not in poller.seen
    asyncio.run(poller.poll())
    assert _start_ms(requests, ADDRESS_A) == FLOOR_MS

    (tmp_path / "state.json").write_text("{not json", encoding="utf-8")
    poller, _ = _reemit_poller(tmp_path, LEDGER_BURST)
    assert poller.durable_boundary_status == "not_restored"


def test_boundary_is_capped_newest_first_and_kept_out_of_poll_history(tmp_path, monkeypatch):
    import crypto_collector.collectors.hyperliquid_wallet_flow as module

    monkeypatch.setattr(module, "DURABLE_BOUNDARY_MAX_FILLS", 2)
    _finished_run(tmp_path, "20260809_000100", WRITTEN_BURST)
    _write_cohort(tmp_path / "cohort.json")
    poller = HyperliquidWalletFlowPoller(
        cohort=load_wallet_flow_cohort(tmp_path / "cohort.json"),
        source_root=tmp_path / "source", state_path=tmp_path / "state.json",
        fetch=lambda request: [], request_pause_seconds=0, clock=lambda: NOW,
        poll_history_path=tmp_path / "history.jsonl",
    )
    asyncio.run(poller.poll())
    assert _state(tmp_path)["durable_boundary_fills"][ADDRESS_A] == {
        "21": HW_MS - 100_000, "5": HW_MS}
    # Three fills sit in the window and the cap is two: the cut is reported.
    assert _state(tmp_path)["per_wallet"][ADDRESS_A]["durable_boundary_truncated"] is True
    history = (tmp_path / "history.jsonl").read_text(encoding="utf-8")
    assert "durable_boundary_fills" not in history
    assert json.loads(history.splitlines()[0])["per_wallet"][ADDRESS_A][
        "durable_boundary_fill_count"] == 2
