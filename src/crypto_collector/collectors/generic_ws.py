from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import AsyncIterator

from ..config import CollectorConfig
from ..market_normalizers import HYPERLIQUID_SUBSCRIBE_SNAPSHOT_KEY
from ..models import RawMessage, utc_now
from .base import BaseCollector

logger = logging.getLogger(__name__)

# A single undecodable frame is skipped (counted in `decode_error_count`), but a
# run of consecutive failures means the wire format itself has drifted (MEXC has
# already retired one protobuf schema) — keep collecting garbage and the segment
# records nothing while looking alive. Past this many consecutive failures the
# stream ends cleanly so the segment finalizes and the worker reconnects fresh.
_MAX_CONSECUTIVE_DECODE_ERRORS = 20

# Two clean server closes within this window count as a close storm: a venue/LB
# that accepts the subscription then immediately closes would otherwise drive a
# zero-delay reconnect loop at connection-storm rates (Binance bans IPs above
# ~300 connects/5min, which then surfaces as handshake 429s).
_CLEAN_CLOSE_STORM_WINDOW_SECONDS = 30.0

# Library-level socket timeouts shared by every live connect (this collector and the
# two Binance depth connects in cli.py).
#
# ping_timeout: while the receive loop is behind (slow disk, late delivery) the pong
# waits in the same queue as the unread frames, so the library default of 20 s closed a
# healthy socket ("sent 1011 keepalive ping timeout") and threw the unread backlog away:
# 226 gaps / 2,593,979 Binance BTCUSDT trade ids, 2026-11-10..12-24. 60 s matches the
# clock-skew gate: past it the rows are late anyway. It stays bounded so a dead socket
# is still noticed; the price is that a half-open one is noticed after up to 80 s
# instead of 40 s where no other watchdog fires first.
#
# close_timeout: at a segment end the peer's close frame sits behind the same unread
# frames, so busy lanes waited the full default 10 s at every rotation. The segment is
# complete by then; nothing read during that wait is kept.
WS_PING_TIMEOUT_SECONDS = 60.0
WS_CLOSE_TIMEOUT_SECONDS = 1.0


def disconnect_reason(exc: BaseException) -> str:
    """Type plus text, bounded: `websockets` raises ConnectionClosedError for every abnormal
    close, and only its text ("sent 1011 ... keepalive ping timeout") tells our own cut
    from a TCP drop or a venue policy close."""
    return f"{type(exc).__name__}: {exc}"[:200]


class GenericWebsocketCollector(BaseCollector):
    def __init__(self, config: CollectorConfig) -> None:
        self.config = config
        self.reference_evidence = None
        self.session_evidence = None  # enabled only by the scoped Bybit depth pipeline
        # Number of times the data-arrival watchdog fired (no data frame within
        # `idle_timeout_seconds`). Read by the pipeline into metrics/summary.jsonl so
        # the health report can see a silent-but-connected feed. Stays 0 when the
        # watchdog is disabled (the default) or never trips.
        self.idle_timeout_count = 0
        # Optional monotonic instant after which the receive loop ends the segment
        # cleanly even while idle (canary duration bound). None = unchanged behavior.
        self.stop_at_monotonic: float | None = None
        # Frames that failed to decode (malformed JSON / protobuf) and were skipped.
        # Surfaced in metrics/summary.jsonl like idle_timeout_count so a quietly
        # rotting feed is visible to the health report.
        self.decode_error_count = 0
        # Times the stream resubscribed on a NEW connection inside this segment. Each one
        # is a hole in the run on a feed without replayable ids (OKX/Bybit trades), which
        # the replay verdict cannot see. Recorded in metrics/summary.jsonl with the reason of
        # the latest drop. Connect attempts that never got to subscribe touch neither.
        self.reconnect_count = 0
        self.last_disconnect_reason: str | None = None

    async def stream(self, limit: int | None = None) -> AsyncIterator[RawMessage]:
        try:
            import websockets
        except ImportError as exc:
            raise RuntimeError("Install the 'websockets' package to use the live collector.") from exc

        if not self.config.websocket_url:
            raise ValueError("websocket_url is required for live collection")

        message_count = 0
        attempt = 0
        consecutive_decode_errors = 0
        clean_close_streak = 0
        last_clean_close_at: float | None = None
        max_attempts = max(1, int(self.config.connect_retries))
        subscribed_before = False
        while True:
            subscribed = False
            try:
                async with websockets.connect(
                    self.config.websocket_url,
                    max_size=self.config.max_message_bytes,
                    ping_timeout=WS_PING_TIMEOUT_SECONDS,
                    close_timeout=WS_CLOSE_TIMEOUT_SECONDS,
                ) as websocket:
                    if self.session_evidence is not None:
                        self.session_evidence.opened(self.config.websocket_url)
                    pending = await self._subscribe(websocket)
                    attempt = 0
                    if subscribed_before:
                        self.reconnect_count += 1
                    subscribed_before = subscribed = True
                    # Hyperliquid answers every subscribe with an unflagged frame of
                    # its most recent prints; mark the first data frame of each
                    # connection so the normalizer can tag it as a replay.
                    snapshot_pending = self.config.subscription_style == "hyperliquid"
                    # Start the app-level keepalive (if configured) only after the
                    # subscription handshake, so a pong reply can never be mistaken
                    # for the subscribe ack. Always torn down in `finally` — on a
                    # reconnect, an exception, or `return` when `limit` is reached —
                    # so a stale ping task can't outlive its socket.
                    keepalive_task = self._start_keepalive(websocket)
                    try:
                        for raw in pending:
                            payload = raw.payload
                            if not self._should_emit(payload):
                                continue
                            if snapshot_pending:
                                payload[HYPERLIQUID_SUBSCRIBE_SNAPSHOT_KEY] = True
                                snapshot_pending = False
                            yield raw
                            message_count += 1
                            if limit is not None and message_count >= limit:
                                return
                        # Data-arrival watchdog: when idle_timeout > 0 each wait for the
                        # next frame is bounded, so a feed that acks then goes silent
                        # can't hang the loop forever. idle_timeout <= 0 (the default)
                        # is the exact `async for message in websocket` behavior.
                        idle_timeout = float(self.config.idle_timeout_seconds or 0.0)
                        reference_mode = bool(self.session_evidence and self.session_evidence.reference_mode)
                        if reference_mode and idle_timeout <= 0:
                            idle_timeout = 30.0
                        depth_deadline = time.monotonic() + idle_timeout
                        message_iter = websocket.__aiter__()
                        while True:
                            try:
                                duration_bound = False
                                remaining = (depth_deadline - time.monotonic()
                                             if reference_mode else idle_timeout)
                                if reference_mode and remaining <= 0:
                                    raise TimeoutError("Depth idle despite reference traffic")
                                stop_at = self.stop_at_monotonic
                                if stop_at is not None:
                                    left = stop_at - time.monotonic()
                                    if left <= 0:
                                        return
                                    if idle_timeout <= 0 or left < remaining:
                                        remaining, duration_bound = left, True
                                if idle_timeout > 0 or stop_at is not None:
                                    message = await asyncio.wait_for(
                                        message_iter.__anext__(), timeout=remaining
                                    )
                                else:
                                    message = await message_iter.__anext__()
                            except StopAsyncIteration:
                                # Server closed the stream cleanly — leave the loop so
                                # the reconnect path below runs (unchanged behavior).
                                break
                            except (asyncio.TimeoutError, TimeoutError):
                                if duration_bound:
                                    # The duration bound, not the feed, ended the wait.
                                    return
                                # No data frame within idle_timeout: the feed acked the
                                # subscription but went silent-but-connected. End the
                                # stream cleanly so the consumer finalizes (writes
                                # metrics + replay summary) and the worker opens a fresh
                                # segment, instead of blocking forever in recv.
                                if self.session_evidence is not None:
                                    self.session_evidence.boundary("idle_timeout")
                                self.idle_timeout_count += 1
                                logger.warning(
                                    "websocket idle timeout source=%s channel=%s "
                                    "timeout=%.1fs idle_timeout_count=%d; ending segment",
                                    self.config.source,
                                    self.config.channel,
                                    idle_timeout,
                                    self.idle_timeout_count,
                                )
                                return
                            # One undecodable frame must not kill the lane: skip it,
                            # count it (the ack-wait path already skips these), and
                            # only end the segment on a sustained decode-failure run.
                            # The raw frame is absent from raw/messages.jsonl either
                            # way — raw stores decoded payloads — so skipping loses
                            # no more than crashing did, and sequence-validated lanes
                            # surface any resulting gap at replay scoring.
                            receipt = self._receipt(message)
                            try:
                                payload = self._decode_frame(message)
                            except Exception as exc:  # noqa: BLE001
                                self._evidence_decode_error(receipt)
                                self.decode_error_count += 1
                                consecutive_decode_errors += 1
                                log = (
                                    logger.warning
                                    if consecutive_decode_errors == 1
                                    else logger.debug
                                )
                                log(
                                    "websocket frame decode failed source=%s channel=%s "
                                    "decode_error_count=%d error=%s",
                                    self.config.source,
                                    self.config.channel,
                                    self.decode_error_count,
                                    exc,
                                )
                                if consecutive_decode_errors >= _MAX_CONSECUTIVE_DECODE_ERRORS:
                                    logger.error(
                                        "websocket frame decode failing persistently "
                                        "source=%s channel=%s consecutive=%d; ending segment",
                                        self.config.source,
                                        self.config.channel,
                                        consecutive_decode_errors,
                                    )
                                    return
                                continue
                            self._decoded(payload, receipt)
                            self._log_venue_notice(payload)
                            consecutive_decode_errors = 0
                            if not self._should_emit(payload):
                                continue
                            if snapshot_pending:
                                payload[HYPERLIQUID_SUBSCRIBE_SNAPSHOT_KEY] = True
                                snapshot_pending = False
                            depth_deadline = time.monotonic() + idle_timeout
                            yield RawMessage(
                                source=self.config.source,
                                received_at=(receipt[0] if receipt else utc_now()),
                                payload=payload,
                                _capture=receipt[1] if receipt else None,
                            )
                            message_count += 1
                            if limit is not None and message_count >= limit:
                                return
                    finally:
                        await self._stop_keepalive(keepalive_task)
                # Server closed the stream cleanly — reconnect so we keep recording.
                # A clean close raises no exception, so `attempt` (reset by each
                # successful subscribe) never accrues backoff on this path. Guard the
                # fast-close storm explicitly: closes spaced wider than the window
                # are normal (24h policy closes) and reconnect immediately.
                self.last_disconnect_reason = "remote_close"
                if self.session_evidence is not None:
                    self.session_evidence.boundary("remote_close")
                logger.warning("websocket closed cleanly; reconnecting source=%s", self.config.source)
                now = asyncio.get_event_loop().time()
                if (
                    last_clean_close_at is not None
                    and (now - last_clean_close_at) < _CLEAN_CLOSE_STORM_WINDOW_SECONDS
                ):
                    clean_close_streak += 1
                    delay = _backoff_delay(
                        attempt=clean_close_streak,
                        base=self.config.retry_backoff_seconds,
                        cap=self.config.max_backoff_seconds,
                    )
                    logger.warning(
                        "websocket clean-close storm source=%s streak=%d delay=%.2fs",
                        self.config.source,
                        clean_close_streak,
                        delay,
                    )
                    await asyncio.sleep(delay)
                else:
                    clean_close_streak = 0
                last_clean_close_at = now
            except Exception as exc:  # noqa: BLE001
                if subscribed:
                    self.last_disconnect_reason = disconnect_reason(exc)
                if self.session_evidence is not None:
                    self.session_evidence.boundary(type(exc).__name__)
                attempt += 1
                if attempt >= max_attempts or not _is_retryable_connect_error(exc):
                    raise
                delay = _backoff_delay(
                    attempt=attempt,
                    base=self.config.retry_backoff_seconds,
                    cap=self.config.max_backoff_seconds,
                )
                logger.warning(
                    "websocket reconnect source=%s attempt=%d delay=%.2fs error=%s",
                    self.config.source,
                    attempt,
                    delay,
                    exc,
                )
                await asyncio.sleep(delay)
            finally:
                if self.session_evidence is not None:
                    self.session_evidence.event("connection_end")

    def _receipt(self, message):
        if self.session_evidence is None:
            return None
        clock = (utc_now(), time.monotonic_ns())
        try:
            return clock[0], self.session_evidence.received(message, clock)
        except Exception as exc:
            self.session_evidence._fail(type(exc).__name__)
            return None

    def _decoded(self, payload, receipt):
        if self.session_evidence is not None and receipt is not None:
            try:
                self.session_evidence.decoded(payload, receipt[1])
            except Exception as exc:
                self.session_evidence._fail(type(exc).__name__)

    def _evidence_decode_error(self, receipt):
        if self.session_evidence is not None:
            self.session_evidence.issue("decode_error")
            self.session_evidence.anchor = False
            self.session_evidence.event("decode_error",
                receive_seq=receipt[1]["receive_seq"] if receipt else None)

    def _start_keepalive(self, websocket: object) -> asyncio.Task | None:
        """Spawn the app-level ping task if configured; otherwise return None.

        Sending happens in a separate task while the main loop awaits `recv` —
        the websockets library permits concurrent send + recv. Bybit's pong reply
        carries no `topic`, so `_should_emit` already drops it from the data path.
        """
        interval = float(self.config.ping_interval_seconds or 0.0)
        message = self.config.ping_message
        if interval <= 0 or not message:
            return None
        return asyncio.ensure_future(self._keepalive_loop(websocket, interval, message))

    async def _keepalive_loop(self, websocket: object, interval: float, message: dict | str) -> None:
        # A dict ping is JSON-encoded (Bybit `{"op":"ping"}`); a str is sent verbatim
        # as a text frame (OKX's v5 keepalive is the bare string "ping").
        payload = message if isinstance(message, str) else json.dumps(message)
        # CancelledError is a BaseException and propagates out of this `except` —
        # so a normal teardown (cancel) ends the task cleanly, while a dead socket
        # (send raises) just ends the ping loop and lets the main loop reconnect.
        try:
            while True:
                await asyncio.sleep(interval)
                await websocket.send(payload)
        except Exception as exc:  # noqa: BLE001
            logger.debug("keepalive ping ended source=%s error=%s", self.config.source, exc)

    async def _stop_keepalive(self, task: asyncio.Task | None) -> None:
        if task is None:
            return
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    def _decode_frame(self, message: object) -> dict:
        """Turn one raw WS frame into a payload dict.

        Default path is `json.loads` — exactly what every JSON venue used before.
        When `config.message_decoder` is set (MEXC), a **binary** frame is handed to
        that callable (protobuf decode) instead; text frames (subscription ack, PONG)
        still go through `json.loads`, so the shared control-frame handling is
        unchanged. Leaving the decoder unset preserves byte-for-byte behavior for
        every other lane, including the live Binance collector.
        """
        decoder = self.config.message_decoder
        if decoder is not None and isinstance(message, (bytes, bytearray)):
            return decoder(bytes(message))
        # Some venues answer the app-level keepalive with a bare text frame rather
        # than JSON (OKX replies the literal "pong" to a "ping"). json.loads would
        # raise on it, so map the control strings to an empty dict that `_should_emit`
        # drops. Other venues send JSON pongs, so this never matches their traffic.
        if isinstance(message, str) and message in ("ping", "pong"):
            return {}
        return json.loads(message)

    async def _subscribe(self, websocket: object) -> list[RawMessage]:
        """Send subscription and wait for an ack. Returns any data frames received during the wait
        so the caller can forward them instead of dropping recorded traffic on the floor."""
        subscription = self._subscription_message()
        if not subscription:
            return []
        await websocket.send(json.dumps(subscription))
        if self.session_evidence is not None:
            self.session_evidence.event("subscribe_sent", payload=subscription)
        timeout = float(self.config.subscription_ack_timeout_seconds)
        if timeout <= 0:
            return []
        buffered: list[RawMessage] = []
        loop = asyncio.get_event_loop()
        deadline = loop.time() + timeout
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise TimeoutError(
                    f"subscription ack timed out for {self.config.source}:{self.config.channel}"
                )
            raw = await asyncio.wait_for(websocket.recv(), timeout=remaining)
            receipt = self._receipt(raw)
            try:
                payload = self._decode_frame(raw)
            except Exception:  # noqa: BLE001 - malformed frame during ack wait; skip it
                # json.loads raises ValueError/TypeError; the optional binary decoder
                # (MEXC protobuf) can raise its own DecodeError. Either way a single
                # undecodable buffered frame is skipped, not fatal to the handshake.
                self._evidence_decode_error(receipt)
                continue
            self._decoded(payload, receipt)
            self._log_venue_notice(payload)
            if self._is_subscription_error(payload):
                raise RuntimeError(f"subscription rejected: {payload}")
            if self._is_subscription_ack(payload):
                return buffered
            if isinstance(payload, dict) and self._should_emit(payload):
                buffered.append(
                    RawMessage(
                        source=self.config.source,
                        received_at=(receipt[0] if receipt else utc_now()),
                        payload=payload,
                        _capture=receipt[1] if receipt else None,
                    )
                )

    def _log_venue_notice(self, payload: object) -> None:
        """Log a venue's own service message, e.g. OKX `{"event":"notice","code":"64010",..}`.

        It is no data frame, so it never reaches the stores. Without this line an announced
        shutdown stays invisible here until the lane goes silent.
        """
        if isinstance(payload, dict) and payload.get("event") == "notice":
            logger.warning(
                "venue notice source=%s channel=%s code=%s msg=%s",
                self.config.source,
                self.config.channel,
                payload.get("code"),
                payload.get("msg"),
            )

    def _is_subscription_ack(self, payload: object) -> bool:
        if not isinstance(payload, dict):
            return False
        if self.config.subscription_style == "coinbase":
            return payload.get("type") == "subscriptions"
        if self.config.subscription_style == "binance":
            return payload.get("result") is None and "id" in payload
        if self.config.subscription_style == "bybit":
            # {"success":true,"ret_msg":"subscribe","op":"subscribe",...}; the pong
            # reply uses op:"ping", so key off op:"subscribe" to avoid matching it.
            return (payload.get("op") == "subscribe" and payload.get("success") is True
                    and (not self.session_evidence or not self.session_evidence.reference_mode
                         or payload.get("req_id") == self.session_evidence.process_session))
        if self.config.subscription_style == "kraken_v2":
            # {"method":"subscribe","success":true,...}; one ack per symbol.
            return payload.get("method") == "subscribe" and payload.get("success") is True
        if self.config.subscription_style == "mexc":
            # {"id":0,"code":0,"msg":"<topic>"}; code 0 = success. The PONG reply also
            # has code 0 + msg:"PONG", but the keepalive only starts AFTER this
            # handshake, so a pong can't be mistaken for the ack here.
            return payload.get("code") == 0 and "msg" in payload
        if self.config.subscription_style == "okx":
            # {"event":"subscribe","arg":{"channel":..,"instId":..},"connId":..}.
            return payload.get("event") == "subscribe"
        if self.config.subscription_style == "hyperliquid":
            # {"channel":"subscriptionResponse","data":{"method":"subscribe",...}}.
            return payload.get("channel") == "subscriptionResponse"
        return False

    def _is_subscription_error(self, payload: object) -> bool:
        if not isinstance(payload, dict):
            return False
        if self.config.subscription_style == "coinbase":
            return payload.get("type") == "error"
        if self.config.subscription_style == "binance":
            error = payload.get("error")
            if isinstance(error, dict) and error:
                return True
            code = payload.get("code")
            return code not in (None, 0)
        if self.config.subscription_style == "bybit":
            return payload.get("op") == "subscribe" and payload.get("success") is False
        if self.config.subscription_style == "kraken_v2":
            return payload.get("method") == "subscribe" and payload.get("success") is False
        if self.config.subscription_style == "mexc":
            # A non-zero code is an error (e.g. a blocked / unknown subscription).
            code = payload.get("code")
            return "code" in payload and code not in (None, 0)
        if self.config.subscription_style == "okx":
            # {"event":"error","code":"60012","msg":..,"connId":..}.
            return payload.get("event") == "error"
        if self.config.subscription_style == "hyperliquid":
            # {"channel":"error","data":"Invalid subscription ..."}.
            return payload.get("channel") == "error"
        return False

    def _subscription_message(self) -> dict[str, object]:
        if self.config.subscription_style == "none":
            return {}
        if self.config.subscription_style == "coinbase":
            return {
                "type": "subscribe",
                "product_ids": [self.config.product],
                "channels": [self.config.channel],
            }
        if self.config.subscription_style == "binance":
            return {
                "method": "SUBSCRIBE",
                "params": [f"{self.config.product.lower()}@{self.config.channel}"],
                "id": 1,
            }
        if self.config.subscription_style == "bybit":
            if self.session_evidence and self.session_evidence.reference_mode:
                from ..session_evidence import TOPIC, TICKER
                return {"op": "subscribe", "args": [TOPIC, TICKER],
                        "req_id": self.session_evidence.process_session}
            # Topic is "<channel>.<symbol>", e.g. "publicTrade.BTCUSDT" or
            # "orderbook.50.BTCUSDT" (the depth level is part of the channel).
            return {
                "op": "subscribe",
                "args": [f"{self.config.channel}.{self.config.product}"],
            }
        if self.config.subscription_style == "kraken_v2":
            return {
                "method": "subscribe",
                "params": {
                    "channel": self.config.channel,
                    "symbol": [self.config.product],
                },
            }
        if self.config.subscription_style == "mexc":
            # config.channel carries the full topic the worker built, e.g.
            # "spot@public.aggre.deals.v3.api.pb@100ms@BTCUSDT" (trades) or
            # "spot@public.limit.depth.v3.api.pb@BTCUSDT@20" (limit depth).
            return {"method": "SUBSCRIPTION", "params": [self.config.channel]}
        if self.config.subscription_style == "okx":
            # One arg object per (channel, instId); the instId carries the market
            # (BTC-USDT spot vs BTC-USDT-SWAP perp). Both use the same public socket.
            return {
                "op": "subscribe",
                "args": [
                    {
                        "channel": self.config.channel,
                        self.config.okx_subscription_key: self.config.product,
                    }
                ],
            }
        if self.config.subscription_style == "hyperliquid":
            # One subscription per (type, coin), e.g. {"type":"trades","coin":"BTC"}.
            return {
                "method": "subscribe",
                "subscription": {"type": self.config.channel, "coin": self.config.product},
            }
        raise ValueError(f"Unsupported subscription_style: {self.config.subscription_style}")

    def _should_emit(self, payload: object) -> bool:
        if not isinstance(payload, dict):
            return False
        if self.config.subscription_style == "binance":
            if payload.get("result") is None and "id" in payload:
                return False
            if payload.get("e") is None and "data" not in payload:
                return False
        if self.config.subscription_style == "coinbase":
            if payload.get("type") in {"subscriptions", "error"}:
                return False
        if self.config.subscription_style == "bybit":
            # Data frames carry a "topic"; acks/pongs carry "op" and no topic.
            if self.session_evidence and self.session_evidence.reference_mode:
                from ..session_evidence import TOPIC
                return payload.get("topic") == TOPIC
            return "topic" in payload
        if self.config.subscription_style == "kraken_v2":
            # Data frames are channel trade/book; drop heartbeat/status/pong + acks.
            return payload.get("channel") in {"trade", "book"} and "data" in payload
        if self.config.subscription_style == "mexc":
            # Decoded protobuf data frames carry "channel" + one of the public bodies;
            # the JSON ack / PONG reply carry code+msg and no channel, so they're dropped.
            return "channel" in payload and (
                "publicAggreDeals" in payload or "publicLimitDepths" in payload
            )
        if self.config.subscription_style == "okx":
            # Data frames carry both "arg" (channel+instId) and "data"; the subscribe
            # ack / error carry "event" and no "data", and the "pong" maps to {} above.
            return "data" in payload and "arg" in payload
        if self.config.subscription_style == "hyperliquid":
            # Data frames are {"channel":<subscribed type>,"data":[...]}; the ack
            # (subscriptionResponse), error and {"channel":"pong"} are dropped.
            return payload.get("channel") == self.config.channel and isinstance(
                payload.get("data"), list
            )
        return True


def _is_retryable_connect_error(exc: BaseException) -> bool:
    if isinstance(exc, (TimeoutError, OSError, asyncio.TimeoutError)):
        return True
    # Name-based checks so this module never imports websockets at module scope.
    # The MRO walk matters: websockets >= 13 raises InvalidStatus (not the legacy
    # InvalidStatusCode) for a non-101 handshake response, so a routine 429/503
    # during venue maintenance was classified non-retryable and crashed the worker
    # on the FIRST attempt. Any InvalidHandshake subclass (InvalidStatus,
    # InvalidMessage, ...) is a transient-or-retryable connect failure.
    names = {klass.__name__ for klass in type(exc).__mro__}
    if names & {
        "ConnectionClosed",
        "ConnectionClosedError",
        "ConnectionClosedOK",
        "InvalidHandshake",
        "InvalidStatusCode",
    }:
        return True
    text = str(exc).lower()
    return any(
        token in text
        for token in (
            "opening handshake",
            "timed out",
            "connection reset",
            "network is unreachable",
            "no route to host",
            "temporary failure in name resolution",
        )
    )


def _backoff_delay(*, attempt: int, base: float, cap: float) -> float:
    base = max(0.0, float(base))
    cap = max(base, float(cap))
    return min(cap, base * (2 ** (attempt - 1)))
