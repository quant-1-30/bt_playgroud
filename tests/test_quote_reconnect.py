
from __future__ import annotations

import asyncio
import logging
import threading
import time

from xtp_service.api import quote_service as Q
from xtp_service.config import XtpQuoteConfig


def _make_service(monkeypatch, calls):
    class MockQuoteApi:
        def __init__(self):
            calls["created"] = calls.get("created", 0) + 1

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

        def unSubscribeMarketData(self, tickers, count, eid):  # 原生方法名 (大写 S), 无小写别名
            calls.setdefault("unsub", []).append((list(tickers), eid))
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


async def test_subscribe_and_resubscribe_pass_dict_specs_to_xtp_api(monkeypatch):
    """锁定 XTP 契约 (容器内不登录探针实测): subscribeMarketData 的 list 元素必须是订阅意图
    dict —— 原生封装对每个元素做 dict(elem), 传 str 会抛 ValueError 并使订阅挂死。
    订阅与断线重订阅都必须原样传 dict。"""
    calls = {"login": 0, "subscribe": [], "exited": False}
    svc = _make_service(monkeypatch, calls)
    await svc.start(asyncio.get_running_loop())
    spec = {"ticker": "600519", "exchange_id": 1}

    svc.subscribe_market_data([spec])
    assert calls["subscribe"][0] == ([spec], 1)

    svc._resubscribe_all()  # 断线重订阅同样必须传 dict
    assert calls["subscribe"][-1] == ([spec], 1)
    await svc.stop()


async def test_reconnect_relogins_on_same_api_without_exit(monkeypatch):
    """回归 (容器内 SDK 日志实证): 断开后 SDK 工作线程已自行退出, 重连若对旧实例 exit() 并重建
    会让进程原生崩溃 (两次真实断线后进程均在数秒内消失, 且无任何重登录记录)。
    必须在同一 API 实例上重新 login, 全程不 exit、不新建实例。"""
    calls = {"login": 0, "subscribe": [], "exited": False}
    svc = _make_service(monkeypatch, calls)
    await svc.start(asyncio.get_running_loop())
    api = svc._api

    api.onDisconnected(10200006)
    for _ in range(80):
        if svc.started and calls["login"] >= 2:
            break
        await asyncio.sleep(0.05)

    assert svc.started and calls["login"] == 2
    assert svc._api is api              # 同一个 API 实例
    assert calls["created"] == 1        # 没有重建
    assert calls["exited"] is False     # 重连过程不 exit

    await svc.stop()
    assert calls["exited"] is True      # 只在 stop 时 exit 一次


async def test_sub_result_failures_are_summarized_per_batch(monkeypatch, caplog):
    """真实 XTP (容器内探针实证): subscribeMarketData 恒返回 0, 额度不足 (11200008) 只在逐只
    onSubMarketData 回调里体现。服务端必须按批汇总告警, 否则"只订到部分标的"完全静默;
    回调仍需原样转发给客户端 (客户端据此校验)。"""
    calls = {"login": 0, "subscribe": [], "exited": False}
    svc = _make_service(monkeypatch, calls)
    await svc.start(asyncio.get_running_loop())
    q = svc.subscribe_events()
    ok = {"error_id": 0, "error_msg": ""}
    quota = {"error_id": 11200008, "error_msg": "tickers or sessions used up"}

    with caplog.at_level(logging.WARNING, logger="xtp_service.api.quote_service"):
        svc._api.onSubMarketData({"ticker": "600000"}, ok, False)
        svc._api.onSubMarketData({"ticker": "600001"}, quota, False)
        svc._api.onSubMarketData({"ticker": "600002"}, quota, True)  # 沪市批末 → 汇总 2 只
        svc._api.onSubMarketData({"ticker": "000001"}, ok, True)  # 深市批全成功 → 无告警
    await asyncio.sleep(0.01)

    warnings = [r.getMessage() for r in caplog.records if "XTP 行情订阅失败" in r.getMessage()]
    assert len(warnings) == 1 and "2 只" in warnings[0] and "11200008" in warnings[0]
    assert svc._sub_fail_count == 0 and svc._sub_fail_sample is None
    frames = [q.get_nowait() for _ in range(4)]
    assert [f["event"] for f in frames] == ["onSubMarketData"] * 4
    assert frames[1]["error"] == quota
    await svc.stop()


async def test_unsubscribe_calls_native_capitalised_name_and_drops_from_resubscribe_set(monkeypatch):
    """回归 (真实 XTP 实测): 原生方法名是 unSubscribeMarketData (大写 S), list 元素必须是 dict。
    此前服务端调用小写 unsubscribeMarketData —— 真实服务器上恒 AttributeError、退订从未生效
    (mock 用的是小写名, 所以单测一直通过)。退订后的标的在重连时也不得再重订阅。"""
    calls = {"login": 0, "subscribe": [], "unsub": [], "exited": False}
    svc = _make_service(monkeypatch, calls)
    await svc.start(asyncio.get_running_loop())
    spec = {"ticker": "600519", "exchange_id": 1}
    svc.subscribe_market_data([spec])

    assert svc.unsubscribe_market_data([spec]) == {"ret": 0, "details": [{"exchange_id": 1, "ret": 0}]}
    assert calls["unsub"] == [([spec], 1)]
    assert svc._subscribed[1] == {}
    svc._resubscribe_all()
    assert len(calls["subscribe"]) == 1  # 只剩最初那次订阅, 退订的未被重订阅
    await svc.stop()
