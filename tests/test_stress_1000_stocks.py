
from __future__ import annotations

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from xtp_service.config import ZmqServerConfig  # noqa: E402
from xtp_service.rpc.handlers import register_handlers  # noqa: E402
from xtp_service.rpc.registry import rpc_registry  # noqa: E402
from xtp_service.transport.pubsub import Broadcaster  # noqa: E402
from xtp_service.transport.zmq_server import ZmqServer  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parent / "client"))
from quote_cache import TopkQuoteCache  # noqa: E402
from zmq_client import ZmqClient  # noqa: E402

N_STOCKS = 1000
BARS = 240


def _free_port():
    import socket
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def _session_minutes() -> list[int]:
    mins = list(range(9 * 60 + 31, 11 * 60 + 31))
    mins += list(range(13 * 60 + 1, 15 * 60 + 1))
    assert len(mins) == BARS
    return mins


def _tickers() -> list[str]:
    return [f"60{i:04d}" for i in range(N_STOCKS // 2)] + [f"00{i:04d}" for i in range(1, N_STOCKS - N_STOCKS // 2 + 1)]


async def test_1000_stocks_zero_drop_on_real_server():
    """真实 ZmqServer 生产配置 (drop_oldest + hwm=4096) 下 1000 标的 240000 tick 无损。"""
    ticks = []
    for b, m in enumerate(_session_minutes()):
        hh, mm = divmod(m, 60)
        dt = 20261123 * 1_000_000_000 + hh * 10_000_000 + mm * 100_000
        px = 10.0 + (b + 1) * 0.01
        for sid in _tickers():
            ticks.append({
                "ticker": sid, "last_price": px, "pre_close_price": 10.0,
                "upper_limit_price": 11.0, "lower_limit_price": 9.0,
                "qty": float((b + 1) * 1000), "turnover": float((b + 1) * 10000),
                "data_time": dt,
            })
    total = len(ticks)

    port = _free_port()
    rpc_registry._handlers.clear()

    class DummyQuote:
        def __init__(self):
            self.sub_called = []
        def subscribe_market_data(self, tickers):
            self.sub_called.extend(tickers)
            for spec in tickers:  # 真实 XTP 在 ack 之后逐只回调订阅结果
                source_q.put_nowait({
                    "event": "onSubMarketData",
                    "data": {"ticker": spec["ticker"], "exchange_id": spec.get("exchange_id")},
                    "error": {"error_id": 0, "error_msg": ""},
                })
            return {"ret": 0}
        def unsubscribe_market_data(self, tickers):
            return {"ret": 0}
        def subscribe_events(self):
            return asyncio.Queue()
        def unsubscribe_events(self, q):
            pass

    dq = DummyQuote()
    register_handlers(trader=None, quote=dq)

    # 生产配置: hwm=4096 + pubsub_maxsize 加大到 65536 + drop_oldest
    cfg = ZmqServerConfig(host="127.0.0.1", port=port, backend_port=port + 1, max_workers=4, hwm=4096, pubsub_maxsize=65536)
    server = ZmqServer(cfg)
    quote_hub = server.setup_hub("quote.subscribe_events", maxsize=65536, drop_policy="drop_oldest")
    source_q: asyncio.Queue = asyncio.Queue()
    bc = Broadcaster(source_q, quote_hub, lambda: server.frontend, "quote")

    srv_task = asyncio.create_task(server.start())
    await asyncio.sleep(0.3)
    bc.start()

    tickers = _tickers()
    client = ZmqClient(f"tcp://127.0.0.1:{port}", timeout=60.0, rcvhwm=65536)
    cache = TopkQuoteCache(client, tickers, hfq_scales={})
    try:
        ack = await cache.start()
        assert ack["result"]["ret"] == 0
        assert len(dq.sub_called) == N_STOCKS, f"订阅 {len(dq.sub_called)} != {N_STOCKS}"

        # 有节奏推送 (每 2000 tick 歇 5ms, 模拟市场节奏, 让客户端追赶, 而非纯突发)
        BATCH = 2000
        for i in range(0, total, BATCH):
            for t in ticks[i : i + BATCH]:
                await source_q.put({"event": "onDepthMarketData", "data": t})
            await asyncio.sleep(0.005)

        # 等客户端全部摄取
        for _ in range(1200):
            if cache.ticks_ingested >= total:
                break
            await asyncio.sleep(0.05)

        assert cache.ticks_ingested == total, (
            f"丢 tick: {cache.ticks_ingested}/{total} (frames_received={cache.frames_received}, hub_dropped={quote_hub.dropped_count})"
        )
        assert quote_hub.dropped_count == 0, f"hub 丢帧: {quote_hub.dropped_count}"
    finally:
        await cache.stop()
        await client.close()
        await bc.stop()
        await server.stop()
        srv_task.cancel()
