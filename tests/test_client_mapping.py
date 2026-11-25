from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "client"))

from quote_cache import (  # noqa: E402
    XTP_EXCHANGE_SH,
    XTP_EXCHANGE_SZ,
    XTP_EXCHANGE_UNKNOWN,
    TopkQuoteCache,
    data_time_to_bar_idx,
)


def _dt(ymd: int, hh: int, mm: int, ss: int = 0, mmm: int = 0) -> int:
    return ymd * 10**9 + hh * 10**7 + mm * 10**5 + ss * 10**3 + mmm


def test_data_time_to_bar_idx_end_labeled_mapping():
    # 09:30 开盘整秒 (含毫秒) 落首根 bar
    assert data_time_to_bar_idx(_dt(20261119, 9, 30)) == 0
    assert data_time_to_bar_idx(_dt(20261119, 9, 30, 0, 500)) == 0
    # 09:31 为 bar 0 的 END 边界
    assert data_time_to_bar_idx(_dt(20261119, 9, 31)) == 0
    # 09:31:30 秒级上取整 -> bar 1
    assert data_time_to_bar_idx(_dt(20261119, 9, 31, 30)) == 1
    # 11:30 早盘末根
    assert data_time_to_bar_idx(_dt(20261119, 11, 30)) == 119
    # 午休 11:30:30 丢弃
    assert data_time_to_bar_idx(_dt(20261119, 11, 30, 30)) == -1
    # 13:00 午后开盘整秒 -> bar 120 (此前被丢弃)
    assert data_time_to_bar_idx(_dt(20261119, 13, 0)) == 120
    assert data_time_to_bar_idx(_dt(20261119, 13, 0, 0, 500)) == 120
    # 13:00:30 上取整 -> bar 120; 13:01 为 bar 120 END 边界
    assert data_time_to_bar_idx(_dt(20261119, 13, 0, 30)) == 120
    assert data_time_to_bar_idx(_dt(20261119, 13, 1)) == 120
    # 15:00 尾盘末根
    assert data_time_to_bar_idx(_dt(20261119, 15, 0)) == 239
    # 15:00:30 盘后丢弃
    assert data_time_to_bar_idx(_dt(20261119, 15, 0, 30)) == -1


def test_exchange_id_distinguishes_sh_sz_and_bse():
    # 上交所
    assert TopkQuoteCache._exchange_id("600519") == XTP_EXCHANGE_SH
    assert TopkQuoteCache._exchange_id("510300") == XTP_EXCHANGE_SH
    assert TopkQuoteCache._exchange_id("900901") == XTP_EXCHANGE_SH
    # 深交所
    assert TopkQuoteCache._exchange_id("000001") == XTP_EXCHANGE_SZ
    assert TopkQuoteCache._exchange_id("300750") == XTP_EXCHANGE_SZ
    # 北交所 -> 不得误映射到深交所
    assert TopkQuoteCache._exchange_id("430047") == XTP_EXCHANGE_UNKNOWN
    assert TopkQuoteCache._exchange_id("832000") == XTP_EXCHANGE_UNKNOWN
    assert TopkQuoteCache._exchange_id("920123") == XTP_EXCHANGE_UNKNOWN
