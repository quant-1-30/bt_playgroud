from __future__ import annotations

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from xtp_service.config import ZmqServerConfig  # noqa: E402
from xtp_service.rpc.handlers import register_handlers  # noqa: E402
from xtp_service.rpc.registry import rpc_registry  # noqa: E402
from xtp_service.transport.zmq_server import ZmqServer  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parent / "client"))
from zmq_client import ZmqClient  # noqa: E402


def _free_port():
    import socket
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


async def test_subscription_does_not_block_worker():
    port = _free_port()
    rpc_registry._handlers.clear()
    register_handlers(trader=None, quote=None)

    @rpc_registry.register("test.long_stream")
    async def _ls(params):
        for i in range(1000):
            yield {"i": i}
            await asyncio.sleep(0.01)

    cfg = ZmqServerConfig(host="127.0.0.1", port=port, backend_port=port + 1, max_workers=2)
    server = ZmqServer(cfg)
    task = asyncio.create_task(server.start())
    await asyncio.sleep(0.5)
    client = ZmqClient(f"tcp://127.0.0.1:{port}", timeout=5.0)
    try:
        await client.connect()
        got = []

        async def _collect():
            async for f in client.subscribe("test.long_stream", {}):
                got.append(f)
                if len(got) >= 3: break

        st = asyncio.create_task(_collect())
        await asyncio.sleep(0.3)
        pr = await asyncio.wait_for(client.call("ping", {}), timeout=3.0)
        assert pr["result"]["pong"] is True
        st.cancel()
        try: await st
        except asyncio.CancelledError: pass
    finally:
        await client.close()
        await server.stop()
        task.cancel()


async def test_high_hwm_under_burst():
    port = _free_port()
    rpc_registry._handlers.clear()
    register_handlers(trader=None, quote=None)

    @rpc_registry.register("test.burst")
    async def _b(params):
        for i in range(5000):
            yield {"i": i}

    cfg = ZmqServerConfig(host="127.0.0.1", port=port, backend_port=port + 1, max_workers=2, hwm=4096)
    server = ZmqServer(cfg)
    task = asyncio.create_task(server.start())
    await asyncio.sleep(0.5)
    client = ZmqClient(f"tcp://127.0.0.1:{port}", timeout=15.0)
    try:
        await client.connect()
        c = 0
        async for f in client.subscribe("test.burst", {}):
            c += 1
        assert c > 4000, f"Only {c} frames"
    finally:
        await client.close()
        await server.stop()
        task.cancel()


async def test_topk_quote_cache_zero_drop_10k_burst():
    """Verify end-to-end Hub + Broadcaster + ZmqClient + TopkQuoteCache ingests 10,000 real-time ticks with 0 dropped frames."""
    from xtp_service.transport.pubsub import Broadcaster
    from quote_cache import TopkQuoteCache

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
    cfg = ZmqServerConfig(host="127.0.0.1", port=port, backend_port=port + 1, max_workers=2, hwm=65536, pubsub_maxsize=65536)
    server = ZmqServer(cfg)
    quote_hub = server.setup_hub("quote.subscribe_events", maxsize=65536, drop_policy="block")
    source_q: asyncio.Queue = asyncio.Queue()
    bc = Broadcaster(source_q, quote_hub, lambda: server.frontend, "quote")

    srv_task = asyncio.create_task(server.start())
    await asyncio.sleep(0.2)
    bc.start()

    tickers = [f"60{i:04d}" for i in range(100)]
    client = ZmqClient(f"tcp://127.0.0.1:{port}", timeout=10.0, rcvhwm=65536)
    cache = TopkQuoteCache(client, tickers, hfq_scales={"600000": 2.0})
    try:
        ack = await cache.start()
        assert ack["result"]["ret"] == 0
        assert len(dq.sub_called) == 100

        # Blast 10,000 continuous depth ticks across 100 sids & bars 09:31..14:50
        n_ticks = 10000
        for k in range(n_ticks):
            t_str = tickers[k % 100]
            # Map k // 100 (0..99) to valid morning minutes 09:31..11:10
            m_tot = 9 * 60 + 31 + (k // 100)
            hh, mm = m_tot // 60, m_tot % 60
            dt_int = 20261119 * 1000000000 + hh * 10000000 + mm * 100000
            await source_q.put({
                "event": "onDepthMarketData",
                "data": {
                    "ticker": t_str,
                    "last_price": 10.0 + (k % 100) * 0.01,
                    "pre_close_price": 9.8,
                    "upper_limit_price": 10.78,
                    "lower_limit_price": 8.82,
                    "qty": float((k // 100 + 1) * 1000),
                    "turnover": float((k // 100 + 1) * 10000),
                    "data_time": dt_int,
                },
            })

        # Wait up to 3s for all 10,000 ticks to arrive
        for _ in range(60):
            if cache.ticks_ingested >= n_ticks:
                break
            await asyncio.sleep(0.05)

        assert quote_hub.dropped_count == 0
        assert cache.ticks_ingested == n_ticks, f"Expected {n_ticks} ticks with 0 drop, got {cache.ticks_ingested}"

        snap = cache.snapshot_bars(up_to_bar_idx=229)
        assert len(snap["sid"]) == 100 * 230
        # Verify Hfq factor=2.0 applied on 600000: close = 10.0 * 2.0 = 20.0, preclose = 9.8 * 2.0 = 19.6
        assert abs(cache.preclose[0] - 19.6) < 1e-9
        assert abs(snap["close"][0] - 20.0) < 1e-9
    finally:
        await cache.stop()
        await client.close()
        await bc.stop()
        await server.stop()
        srv_task.cancel()
