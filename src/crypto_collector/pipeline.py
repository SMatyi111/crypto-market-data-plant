from __future__ import annotations

import logging
import sys
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from .collectors.base import BaseCollector
from .models import RawMessage, utc_now
from .normalizer import GenericL3Normalizer
from .quality import QualityGate
from .storage import JsonlSink, ParquetDatasetSink, RotatingJsonlSink, RunPaths

logger = logging.getLogger(__name__)


# Batched-fsync defaults for the raw/clean/quarantine JSONL sinks. Per-event fsync is
# disk-latency-bound and caps a hot lane's sustainable events/sec below the feed rate,
# so the backlog grows past the 60s clock-skew gate and valid events stop promoting.
# Flushing every line (so the OS holds only whole lines — no torn tail on a hard kill)
# while fsyncing only every N events OR every ~200 ms raises that ceiling, and a clean
# shutdown still fsyncs the final batch (no loss on a normal stop). Tune per lane via the
# fsync_interval_events / fsync_interval_ms knobs in the ops config.
DEFAULT_FSYNC_INTERVAL_EVENTS = 64
DEFAULT_FSYNC_INTERVAL_MS = 200.0


@dataclass(slots=True)
class RunSummary:
    raw_messages: int = 0
    clean_events: int = 0
    quarantined_events: int = 0
    deadline_reached: bool = False
    # Set only when an optional byte/duration budget ended the segment before the
    # next frame was written (canary lanes); None for every ordinary lane.
    stop_reason: str | None = None
    # Why the segment ended: deadline, limit, the budget's stop reason, unexpected_end,
    # or the exception type name. Not part of the metrics row.
    reason: str | None = None

    def to_dict(self) -> dict[str, int | bool | str | None]:
        return {
            "raw_messages": self.raw_messages,
            "clean_events": self.clean_events,
            "quarantined_events": self.quarantined_events,
            "deadline_reached": self.deadline_reached,
            "stop_reason": self.stop_reason,
        }


class CollectorPipeline:
    def __init__(
        self,
        *,
        collector: BaseCollector,
        normalizer: GenericL3Normalizer,
        quality_gate: QualityGate,
        run_paths: RunPaths,
        normalized_root: Path | None = None,
        raw_rotate_bytes: int = 512 * 1024 * 1024,
        metrics_flush_every: int = 1000,
        jsonl_fsync: bool = True,
        fsync_interval_events: int = DEFAULT_FSYNC_INTERVAL_EVENTS,
        fsync_interval_ms: float = DEFAULT_FSYNC_INTERVAL_MS,
        budget: object | None = None,
    ) -> None:
        self.metrics_flush_every = max(0, int(metrics_flush_every))
        self.collector = collector
        # Optional pre-write byte/duration admission (canary lanes only). `admit_frame()`
        # returns None or the reason the segment must end BEFORE the next frame is
        # written; `consumed(n)` accounts the bytes the sinks wrote for an admitted
        # frame and may return an overshoot reason. None leaves every lane unchanged.
        self.budget = budget
        self.normalizer = normalizer
        self.quality_gate = quality_gate
        # The three data sinks share the lane's fsync posture. When fsync is on it is
        # BATCHED (every line flushed; fsync amortized over fsync_interval_events /
        # fsync_interval_ms) so a high-tick lane's throughput isn't capped by per-line
        # fsync latency. See DEFAULT_FSYNC_INTERVAL_* above.
        fsync_kwargs = {
            "fsync_interval_events": fsync_interval_events,
            "fsync_interval_ms": fsync_interval_ms,
        }
        # Raw traffic is the fastest-growing file; rotate it so a long-running
        # collector doesn't produce a single multi-GB messages.jsonl. The streamed
        # per-file account is opt-in and only the optional Bybit session-evidence
        # lane pays for it (one SHA256 update per raw line).
        self.raw_sink = RotatingJsonlSink(
            run_paths.raw,
            "messages.jsonl",
            max_bytes=raw_rotate_bytes,
            fsync=jsonl_fsync,
            ledger=getattr(collector, "session_evidence", None) is not None,
            **fsync_kwargs,
        )
        self.clean_sink = JsonlSink(run_paths.clean, "events.jsonl", fsync=jsonl_fsync, **fsync_kwargs)
        self.quarantine_sink = JsonlSink(
            run_paths.quarantine, "events.jsonl", fsync=jsonl_fsync, **fsync_kwargs
        )
        # Metrics are written ~once per metrics_flush_every frames (and once at close), so
        # the fsync cost is negligible — keep them on the per-event durable default so the
        # latest replay/health summary is always on disk for external monitors.
        self.metrics_sink = JsonlSink(run_paths.metrics, "summary.jsonl")
        self.parquet_sink = ParquetDatasetSink(normalized_root) if normalized_root else None

    async def run(
        self,
        limit: int | None = None,
        *,
        deadline_utc: datetime | None = None,
    ) -> RunSummary:
        """Run the pipeline until the collector stream ends, `limit` is reached, or
        the wall clock crosses `deadline_utc` (for day-bounded rotation). The deadline
        check happens after each frame so partial work is flushed in the existing
        finally block.

        `limit` bounds **frames** (raw WS messages), not normalized events. For
        single-event venues (Binance, Coinbase) one frame is one event so the two are
        the same; for batched venues (Bybit `publicTrade`, Kraken `trade`) one frame
        fans out to several events via `normalize_many`, so a frame-bounded segment can
        contain more clean events than `limit`."""
        summary = RunSummary()
        evidence = getattr(self.collector, "session_evidence", None)
        references = getattr(self.collector, "reference_evidence", None)
        budget = self.budget
        accounted_bytes = 0
        stream = self.collector.stream(limit=limit)
        reason = "exception"
        try:
            if references is not None:
                references.start()
            async for raw in stream:
                if budget is not None:
                    refusal = budget.admit_frame()
                    if refusal is not None:
                        # The frame just received is NOT written: the budget or the
                        # clock refused it. Files stay whole; the finally block closes.
                        summary.stop_reason = str(refusal)
                        break
                summary.raw_messages += 1
                self.raw_sink.write(raw.to_dict())
                if evidence is not None:
                    try:
                        evidence.written(raw, summary.raw_messages)
                    except Exception as exc:
                        evidence._fail(type(exc).__name__)

                for normalized in _normalize_events(self.normalizer, raw):
                    verdict = self.quality_gate.validate(normalized)
                    if verdict.accepted:
                        summary.clean_events += 1
                        normalized_row = normalized.to_dict()
                        self.clean_sink.write(normalized_row)
                        if self.parquet_sink is not None:
                            self.parquet_sink.write(normalized_row)
                    else:
                        summary.quarantined_events += 1
                        quarantined_row = normalized.to_dict()
                        quarantined_row["reasons"] = verdict.reasons
                        self.quarantine_sink.write(quarantined_row)

                if budget is not None:
                    total = self._bytes_written()
                    overshoot = budget.consumed(total - accounted_bytes)
                    accounted_bytes = total
                    if overshoot is not None:
                        summary.stop_reason = str(overshoot)
                        break

                if deadline_utc is not None and utc_now() >= deadline_utc:
                    summary.deadline_reached = True
                    break

                if (
                    self.metrics_flush_every
                    and summary.raw_messages % self.metrics_flush_every == 0
                ):
                    # Stream partial metrics so external monitors see in-flight state
                    # instead of having to wait for shutdown to learn the gate is
                    # quarantining 30% of events.
                    self.metrics_sink.write(
                        {
                            **summary.to_dict(),
                            "reject_counts": self.quality_gate.metrics(),
                            "idle_timeout_count": getattr(self.collector, "idle_timeout_count", 0),
                            "decode_error_count": getattr(self.collector, "decode_error_count", 0),
                            "reconnect_count": getattr(self.collector, "reconnect_count", 0),
                            "last_disconnect_reason": getattr(
                                self.collector, "last_disconnect_reason", None
                            ),
                            "partial": True,
                        }
                    )
            reason = ("deadline" if summary.deadline_reached else
                      "limit" if limit is not None and summary.raw_messages >= limit else
                      summary.stop_reason or "unexpected_end")
            summary.reason = reason
        finally:
            # Always flush, even on cancellation / exception, so buffered Parquet rows
            # and the summary metrics are persisted instead of lost on shutdown. Each
            # cleanup step is isolated: a failing metrics write (disk full) must not
            # skip the parquet flush, and neither may skip the JSONL closes — the raw
            # sink's final fsync is the durability promise this shutdown path exists
            # for. The first cleanup failure is re-raised only when no exception is
            # already propagating, so the original error is never masked.
            cleanup_error: BaseException | None = None
            if sys.exc_info()[0] is not None:
                summary.reason = sys.exc_info()[0].__name__
            if evidence is not None or budget is not None:
                if sys.exc_info()[0] is not None:
                    reason = sys.exc_info()[0].__name__
                try:
                    await stream.aclose()
                except BaseException as exc:
                    cleanup_error = exc
                    if evidence is not None:
                        evidence.issue("stream_close_failed")
            try:
                self.metrics_sink.write(
                    {
                        **summary.to_dict(),
                        "reject_counts": self.quality_gate.metrics(),
                        # Surface the data-arrival watchdog count so the health report can
                        # see a feed that went silent-but-connected (0 when disabled / never
                        # tripped). getattr keeps non-WS collectors (mock) working.
                        "idle_timeout_count": getattr(self.collector, "idle_timeout_count", 0),
                        "decode_error_count": getattr(self.collector, "decode_error_count", 0),
                        # Connections lost and reopened inside the run: a hole that a
                        # none_native replay verdict cannot detect.
                        "reconnect_count": getattr(self.collector, "reconnect_count", 0),
                        "last_disconnect_reason": getattr(
                            self.collector, "last_disconnect_reason", None
                        ),
                        "partial": False,
                    }
                )
            except Exception as exc:  # noqa: BLE001
                cleanup_error = exc
                logger.exception("pipeline shutdown: metrics write failed")
            try:
                if self.parquet_sink is not None:
                    self.parquet_sink.flush()
            except Exception as exc:  # noqa: BLE001
                cleanup_error = cleanup_error or exc
                logger.exception("pipeline shutdown: parquet flush failed")
            for sink in (self.raw_sink, self.clean_sink, self.quarantine_sink):
                close = getattr(sink, "close", None)
                if callable(close):
                    try:
                        close()
                    except Exception as exc:  # noqa: BLE001
                        cleanup_error = cleanup_error or exc
                        logger.exception("pipeline shutdown: sink close failed")
            if evidence is not None:
                # Hand over the raw sink's streamed account only now, after the sinks
                # closed: terminal publication must not reread every raw file inside
                # its bounded wait, and the account must describe closed files.
                try:
                    ledger = getattr(self.raw_sink, "ledger", None)
                    evidence.attach_raw_ledger(ledger() if callable(ledger) else None)
                except Exception:  # noqa: BLE001
                    evidence._fail("raw_ledger_invalid")
                if references is not None:
                    references.close(reason=reason, sinks_closed=cleanup_error is None)
                else:
                    evidence.finish(reason=reason, sinks_closed=cleanup_error is None)
            if budget is not None:
                # Account the shutdown metrics row and any final sink bytes too.
                budget.consumed(self._bytes_written() - accounted_bytes)
            if cleanup_error is not None and sys.exc_info()[0] is None:
                raise cleanup_error
        return summary

    def _bytes_written(self) -> int:
        return (self.raw_sink.bytes_written + self.clean_sink.bytes_written
                + self.quarantine_sink.bytes_written + self.metrics_sink.bytes_written)


def _normalize_events(normalizer: object, raw: RawMessage) -> list:
    """Normalize one raw frame into one-or-more normalized events.

    Most venues map a WS frame to a single event and expose only `normalize`. Batched
    venues (Bybit `publicTrade`, Kraken `trade`/`book`) deliver an array of events per
    frame and expose `normalize_many` instead. Preferring `normalize_many` when present
    keeps the fan-out logic with the venue-specific normalizer and leaves the existing
    single-event normalizers (and this pipeline's per-event accounting) unchanged."""
    normalize_many = getattr(normalizer, "normalize_many", None)
    if callable(normalize_many):
        return list(normalize_many(raw))
    return [normalizer.normalize(raw)]

