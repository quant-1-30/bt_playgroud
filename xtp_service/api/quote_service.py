from __future__ import annotations

import asyncio
import logging

from typing import Any, Optional
from ..config import XtpQuoteConfig
from .base import XtpBaseService, to_serializable

log = logging.getLogger(__name__)

_MAX_BACKOFF = 30.0  


def _make_spi_class(quote_base: type) -> type:
    """XTP QuoteApi SPI and  delegate to QuoteService"""

    class _QuoteSpi(quote_base):  # type: ignore[misc, valid-type]
        _owner: Optional["QuoteService"] = None

        def onDisconnected(self, reason):
            if self._owner:
                self._owner._on_disconnected(reason)

        def onError(self, data):
            if self._owner:
                self._owner._emit_event("onError", None, data)

        def onSubMarketData(self, data, error, last):
            if self._owner:
                self._owner._on_sub_result(data, error, last)

        def onDepthMarketData(self, data, *args):
            if self._owner:
                self._owner._emit_event("onDepthMarketData", data, None)

        def onSubOrderBook(self, data, error, last):
            if self._owner:
                self._owner._emit_event("onSubOrderBook", data, error)

        def onOrderBook(self, data):
            if self._owner:
                self._owner._emit_event("onOrderBook", data, None)

        def onSubTickByTick(self, data, error, last):
            if self._owner:
                self._owner._emit_event("onSubTickByTick", data, error)

        def onTickByTick(self, data):
            if self._owner:
                self._owner._emit_event("onTickByTick", data, None)

        def onSubscribeAllMarketData(self, exchange_id, error):
            if self._owner:
                self._owner._emit_event("onSubscribeAllMarketData", {"exchange_id": exchange_id}, error)

    _QuoteSpi.__name__ = "_QuoteSpi"
    return _QuoteSpi


class QuoteService(XtpBaseService):

    def __init__(self, cfg: XtpQuoteConfig) -> None:
        super().__init__(cfg)
        self._vnxtpquote = None
        # exchange_id -> {ticker_name: ticker_dict}, 
        self._subscribed: dict[int, dict[str, dict]] = {}
        self._reconnect_task: Optional[asyncio.Task] = None
        self._stopping = False
        # 当前一批订阅回调里的失败计数与样例 (回调 last=True 时汇总告警并归零)
        self._sub_fail_count = 0
        self._sub_fail_sample: Any = None

    # ------------------------------------------------------------------
    # lifecycle
    # ------------------------------------------------------------------
    async def start(self, loop: asyncio.AbstractEventLoop) -> None:
        from . import import_quote_api

        self._loop = loop
        self._vnxtpquote = import_quote_api()
        SpiClass = _make_spi_class(self._vnxtpquote.QuoteApi)
        api = SpiClass()
        api._owner = self
        api.createQuoteApi(self._cfg.client_id, self._cfg.log_path, self._cfg.log_level)
        api.setHeartBeatInterval(self._cfg.heartbeat_interval)
        self._api = api
        self._login()
        self._started = True
        log.info("XTP quote logged in")

    def _login(self) -> None:
        ret = self._api.login(self._cfg.ip, self._cfg.port, self._cfg.user, self._cfg.password, 1, "")
        if ret != 0:
            raise RuntimeError(f"XTP quote login failed: {self._api.getApiLastError()}")

    def _on_sub_result(self, data: Any, error: Any, last: Any) -> None:
        err_id = error.get("error_id") if isinstance(error, dict) else None
        if err_id:
            self._sub_fail_count += 1
            self._sub_fail_sample = (data.get("ticker") if isinstance(data, dict) else None, error)
        if last:
            n, sample = self._sub_fail_count, self._sub_fail_sample
            if n:
                log.warning("XTP 行情订阅失败 %d 只, 例如 %s: %s", n, sample[0], sample[1])
            self._sub_fail_count, self._sub_fail_sample = 0, None
        self._emit_event("onSubMarketData", data, error)

    async def stop(self) -> None:
        self._stopping = True
        if self._reconnect_task is not None and not self._reconnect_task.done():
            self._reconnect_task.cancel()
            try:
                await self._reconnect_task
            except asyncio.CancelledError:
                pass
            self._reconnect_task = None
        if self._api is not None:
            try:
                self._api.exit()
            except Exception:
                pass
            self._api = None
        self._started = False
        self._force_wake_subscribers()

    # ------------------------------------------------------------------
    # reconnect
    # ------------------------------------------------------------------
    def _on_disconnected(self, reason: Any) -> None:
        """C++ SPI"""
        self._started = False
        log.warning("XTP quote disconnected: reason=%s, 触发重连", reason)
        self._emit_event("onDisconnected", {"reason": reason})
        if self._loop is not None and not self._stopping:
            self._loop.call_soon_threadsafe(self._schedule_reconnect)

    def _schedule_reconnect(self) -> None:
        if self._reconnect_task is None or self._reconnect_task.done():
            self._reconnect_task = self._loop.create_task(self._reconnect_loop())

    async def _reconnect_loop(self) -> None:
        backoff = 1.0
        while not self._stopping:
            await asyncio.sleep(backoff)
            try:
                await asyncio.to_thread(self._reconnect_once)
                self._started = True
                log.info("XTP quote reconnected (重订阅 %d 个分组)", len(self._subscribed))
                self._reconnect_task = None
                return
            except Exception as e:
                log.warning("XTP quote 重连失败: %s, %.0fs 后重试", e, backoff)
                backoff = min(backoff * 2, _MAX_BACKOFF)
        self._reconnect_task = None

    def _reconnect_once(self) -> None:
        self._login()
        self._resubscribe_all()

    def _resubscribe_all(self) -> None:
        for eid, bucket in list(self._subscribed.items()):
            if not bucket:
                continue  
            items = list(bucket.values())
            r = self._api.subscribeMarketData(items, len(items), eid)
            if r != 0:
                log.warning("exchange_id=%s ret=%s", eid, r)

    # ------------------------------------------------------------------
    # QuoteService
    # ------------------------------------------------------------------
    def subscribe_market_data(self, tickers: list) -> dict:
        if not tickers:
            return {"ret": 0}
        if not self._started:
            return {"ret": -1, "error": "quote disconnected"}
        for t in tickers:
            eid = t.get("exchange_id", 2) if isinstance(t, dict) else 2
            name = t.get("ticker") if isinstance(t, dict) else str(t)
            self._subscribed.setdefault(eid, {})[name] = t
        return self._grouped_call(tickers, self._api.subscribeMarketData)

    def unsubscribe_market_data(self, tickers: list) -> dict:
        if not tickers:
            return {"ret": 0}
        for t in tickers:
            eid = t.get("exchange_id", 2) if isinstance(t, dict) else 2
            name = t.get("ticker") if isinstance(t, dict) else str(t)
            self._subscribed.get(eid, {}).pop(name, None)
        
        return self._grouped_call(tickers, self._api.unSubscribeMarketData)

    def _grouped_call(self, tickers: list, api_fn) -> dict:
        groups: dict[int, list] = {}
        for t in tickers:
            eid = t.get("exchange_id", 2) if isinstance(t, dict) else 2
            groups.setdefault(eid, []).append(t)

        rets = []
        for eid, items in groups.items():
            r = api_fn(items, len(items), eid)
            rets.append(r)
        overall = 0 if all(r == 0 for r in rets) else next(r for r in rets if r != 0)
        return {"ret": overall, "details": [{"exchange_id": eid, "ret": r} for eid, r in zip(groups.keys(), rets)]}
