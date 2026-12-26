"""OKX retires websocket port 8443 on 2027-01-11 and says so in a `notice` frame on every connection."""

import asyncio
import json
import logging
import sys
from pathlib import Path
from types import SimpleNamespace

from crypto_collector import cli
from crypto_collector.collectors.generic_ws import GenericWebsocketCollector
from crypto_collector.config import CollectorConfig

NOTICE = {"event": "notice", "code": "64010", "msg": "WebSocket port 8443 will be retired soon."}
ACK = {"event": "subscribe", "arg": {"channel": "trades", "instId": "BTC-USDT"}}


def _frame(n):
    return {"arg": {"channel": "trades", "instId": "BTC-USDT"}, "data": [{"tradeId": str(n)}]}


class _Socket:
    def __init__(self, handshake, frames):
        self._handshake, self._frames = list(handshake), list(frames)

    async def send(self, _message):
        return None

    async def recv(self):
        if self._handshake:
            return json.dumps(self._handshake.pop(0))
        await asyncio.sleep(3600)

    def __aiter__(self):
        return self

    async def __anext__(self):
        if self._frames:
            return json.dumps(self._frames.pop(0))
        await asyncio.sleep(3600)


class _Conn:
    def __init__(self, ws):
        self.ws = ws

    async def __aenter__(self):
        return self.ws

    async def __aexit__(self, *_exc):
        return False


def _run(monkeypatch, handshake, frames, limit):
    ws = _Socket(handshake, frames)
    monkeypatch.setitem(sys.modules, "websockets", SimpleNamespace(connect=lambda url, **kw: _Conn(ws)))
    collector = GenericWebsocketCollector(
        CollectorConfig(source="okx", output_root=Path("data"), product="BTC-USDT", channel="trades",
                        websocket_url="wss://example.test", subscription_style="okx")
    )

    async def drive():
        return [raw async for raw in collector.stream(limit=limit)]

    return asyncio.run(drive())


def _notices(caplog):
    return [r.getMessage() for r in caplog.records if "venue notice" in r.getMessage()]


def test_okx_lanes_do_not_use_the_retired_port():
    assert cli._OKX_WS_URL == "wss://ws.okx.com/ws/v5/public"


def test_notice_before_the_ack_is_logged_and_does_not_end_the_handshake(monkeypatch, caplog):
    with caplog.at_level(logging.WARNING):
        raws = _run(monkeypatch, [NOTICE, ACK], [_frame(1)], limit=1)
    assert [r.payload["data"][0]["tradeId"] for r in raws] == ["1"]
    assert len(_notices(caplog)) == 1 and "code=64010" in _notices(caplog)[0]


def test_notice_between_data_frames_is_logged_and_not_stored(monkeypatch, caplog):
    with caplog.at_level(logging.WARNING):
        raws = _run(monkeypatch, [ACK], [_frame(1), NOTICE, _frame(2)], limit=2)
    assert [r.payload["data"][0]["tradeId"] for r in raws] == ["1", "2"]
    assert len(_notices(caplog)) == 1


def test_ordinary_frames_log_no_notice(monkeypatch, caplog):
    with caplog.at_level(logging.WARNING):
        _run(monkeypatch, [ACK], [_frame(1), _frame(2)], limit=2)
    assert _notices(caplog) == []
