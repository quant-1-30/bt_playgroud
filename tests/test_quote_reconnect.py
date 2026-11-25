
from __future__ import annotations

import asyncio
import threading
import time

from xtp_service.api import quote_service as Q
from xtp_service.config import XtpQuoteConfig


def _make_service(monkeypatch, calls):
    class MockQuoteApi:
        def createQuoteApi(self, *a):
            pass

        def setHeartBeatInterval(self, *a):
            pass

        def login(self, *a):
            calls["login"] += 1
            return 0

        def subscribeMarketData(self, tickers, count, eid):
            calls["subscribe"].append((list(tickers), eid))
            return 0

        def unsubscribeMarketData(self, *a):
            return 0

        def exit(self):
            calls["exited"] = True

        def getApiLastError(self):
            return {}

    class FakeVnxtpquote:
        QuoteApi = MockQuoteApi

    monkeypatch.setattr("xtp_service.api.import_quote_api", lambda: FakeVnxtpquote)
    return Q.QuoteService(XtpQuoteConfig(ip="x", user="u", password="p"))


async def test_quote_service_reconnects_and_resubscribes(monkeypatch):
    calls = {"login": 0, "subscribe": [], "exited": False}
    svc = _make_service(monkeypatch, calls)

    await svc.start(asyncio.get_running_loop())
    assert svc.started and calls["login"] == 1

    # 订阅 SH + SZ 两市场
    r = svc.subscribe_market_data([
        {"ticker": "600519", "exchange_id": 1},
        {"ticker": "000001", "exchange_id": 2},
    ])
    assert r["ret"] == 0 and len(calls["subscribe"]) == 2  # 按 exchange 分组

    # 断连期间订阅应返回明确错误
    svc._api.onDisconnected(10200006)
    assert not svc.started
    assert svc.subscribe_market_data([{"ticker": "600519", "exchange_id": 1}])["ret"] == -1

    # 等待自动重连 + 重订阅 (退避 1s 起)
    for _ in range(80):
        if svc.started and calls["login"] >= 2:
            break
        await asyncio.sleep(0.05)

    assert svc.started, "重连未完成"
    assert calls["login"] == 2, "应重新登录一次"
    # 原始订阅 2 次 + 重订阅 2 次 = 4
    assert len(calls["subscribe"]) == 4

    await svc.stop()
    assert calls["exited"]


async def test_quote_service_no_resubscribe_when_nothing_subscribed(monkeypatch):
    calls = {"login": 0, "subscribe": [], "exited": False}
    svc = _make_service(monkeypatch, calls)

    await svc.start(asyncio.get_running_loop())
    svc._api.onDisconnected(10200006)

    for _ in range(80):
        if svc.started and calls["login"] >= 2:
            break
        await asyncio.sleep(0.05)

    assert svc.started
    assert calls["subscribe"] == [], "无订阅意图时重连不应重订阅"

    await svc.stop()


async def test_reconnect_blocking_login_does_not_freeze_loop(monkeypatch):
    """回归: 重连的 login 是阻塞原生调用, 必须在线程池执行, 不得冻死事件循环。"""
    calls = {"login": 0, "exited": False}

    class BlockingQuoteApi:
        def createQuoteApi(self, *a):
            pass

        def setHeartBeatInterval(self, *a):
            pass

        def login(self, *a):
            calls["login"] += 1
            time.sleep(2.0)  # 模拟卡住的原生调用 (曾把整个 loop 冻死)
            return 0

        def subscribeMarketData(self, tickers, count, eid):
            return 0

        def exit(self):
            calls["exited"] = True

        def getApiLastError(self):
            return {}

    class FakeVnxtpquote:
        QuoteApi = BlockingQuoteApi

    monkeypatch.setattr("xtp_service.api.import_quote_api", lambda: FakeVnxtpquote)
    svc = Q.QuoteService(XtpQuoteConfig(ip="x", user="u", password="p"))
    await svc.start(asyncio.get_running_loop())
    svc._api.onDisconnected(10200006)

    # login 阻塞期间事件循环必须保持可调度 (heartbeat 持续跳动, 且能完成重连)
    beats = 0
    t0 = time.monotonic()
    while not svc.started:
        beats += 1
        await asyncio.sleep(0.05)
        assert time.monotonic() - t0 < 10.0, "重连超时"

    assert calls["login"] == 2, "断线后应重新登录一次"
    assert beats >= 5, "重连期间事件循环被阻塞 (heartbeat 停止)"
    await svc.stop()


async def test_reconnect_login_failure_is_retried(monkeypatch):
    """回归: 重连失败 (login 抛异常) 应退避重试直到成功; 成败由真实返回判定。"""
    calls = {"login": 0}

    class FlakyQuoteApi:
        def createQuoteApi(self, *a):
            pass

        def setHeartBeatInterval(self, *a):
            pass

        def login(self, *a):
            calls["login"] += 1
            if calls["login"] in (2, 3):  # 初始登录成功, 前两次重连失败
                raise RuntimeError("login rejected")
            return 0

        def subscribeMarketData(self, tickers, count, eid):
            return 0

        def exit(self):
            pass

        def getApiLastError(self):
            return {}

    class FakeVnxtpquote:
        QuoteApi = FlakyQuoteApi

    monkeypatch.setattr("xtp_service.api.import_quote_api", lambda: FakeVnxtpquote)
    svc = Q.QuoteService(XtpQuoteConfig(ip="x", user="u", password="p"))
    await svc.start(asyncio.get_running_loop())
    svc._api.onDisconnected(10200006)

    t0 = time.monotonic()
    while not svc.started:
        await asyncio.sleep(0.05)
        assert time.monotonic() - t0 < 15.0, "重连未在预期内完成"

    assert calls["login"] == 4, "初始登录 + 两次失败重连 + 一次成功 (退避重试)"
    await svc.stop()


async def test_reconnect_no_concurrent_attempts_during_slow_login(monkeypatch):
    """回归: 未完成的慢 login 不得触发并发重连; 单次尝试, 成败由真实返回决定。"""
    gate = threading.Event()
    calls = {"login": 0}

    class GatedQuoteApi:
        def createQuoteApi(self, *a):
            pass

        def setHeartBeatInterval(self, *a):
            pass

        def login(self, *a):
            calls["login"] += 1
            if calls["login"] >= 2:  # 仅重连的 login 挂起 (初始登录即时返回)
                gate.wait(10.0)
            return 0

        def subscribeMarketData(self, tickers, count, eid):
            return 0

        def exit(self):
            pass

        def getApiLastError(self):
            return {}

    class FakeVnxtpquote:
        QuoteApi = GatedQuoteApi

    monkeypatch.setattr("xtp_service.api.import_quote_api", lambda: FakeVnxtpquote)
    svc = Q.QuoteService(XtpQuoteConfig(ip="x", user="u", password="p"))
    await svc.start(asyncio.get_running_loop())
    svc._api.onDisconnected(10200006)

    # 越过 backoff=1s 的首试窗口后, 重连 login 仍在挂起: 不得堆叠并发重连
    await asyncio.sleep(1.5)
    assert calls["login"] == 2, "慢 login 期间不得堆叠并发重连 (恰好一次重连尝试)"
    assert not svc.started

    gate.set()  # 放行 → 单次尝试完成 → 重连成功, 且不再重复登录
    t0 = time.monotonic()
    while not svc.started:
        await asyncio.sleep(0.05)
        assert time.monotonic() - t0 < 5.0, "放行后重连未完成"

    assert calls["login"] == 2, "一次成功即止, 不得再次登录"
    await svc.stop()
