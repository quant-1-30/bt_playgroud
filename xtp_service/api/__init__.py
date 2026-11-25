"""XTP 原生 API 封装层（仅在 x86-64 Linux 容器内可用）。

对 vnxtptrader.so / vnxtpquote.so 做延迟导入，失败时给出清晰报错。
SPI 回调（C++ 线程）通过 asyncio.Queue + loop.call_soon_threadsafe 桥接到事件循环。
"""
from __future__ import annotations

import ctypes
import sys
from pathlib import Path


def load_native_libs(native_dir: Path) -> None:
    """把原生库目录加入搜索路径并预加载 XTP C++ 依赖。

    native_dir 形如 .../xtp_service/native, 其下含:
      vnxtptrader.so / vnxtpquote.so        (Boost.Python 封装, 经 import 加载)
      libxtptraderapi.so / libxtpquoteapi.so (C++ 实现, 是封装的 DT_NEEDED 依赖)

    用 ctypes.CDLL 带全路径预加载 C++ 实现库: glibc 的 dlopen 不拾取进程启动后
    经 os.environ 改写的 LD_LIBRARY_PATH, 预加载后 import vnxtp*.so 时依赖已就位。
    """
    native_dir = Path(native_dir)
    p = str(native_dir)
    if p not in sys.path:
        sys.path.insert(0, p)
    if sys.platform.startswith("linux"):
        for lib in ("libxtpquoteapi.so", "libxtptraderapi.so"):
            ctypes.CDLL(str(native_dir / lib))


def import_trader_api():
    """延迟导入 vnxtptrader；失败给清晰提示。"""
    try:
        import vnxtptrader  # noqa: F401
        return vnxtptrader
    except Exception as e:
        raise RuntimeError(
            "无法加载 vnxtptrader.so：请确认在 x86-64 Linux 容器内运行，"
            f"且已通过 load_native_libs() 设置库路径。原始错误：{e}"
        ) from e


def import_quote_api():
    """延迟导入 vnxtpquote；失败给清晰提示。"""
    try:
        import vnxtpquote  # noqa: F401
        return vnxtpquote
    except Exception as e:
        raise RuntimeError(
            "无法加载 vnxtpquote.so：请确认在 x86-64 Linux 容器内运行，"
            f"且已通过 load_native_libs() 设置库路径。原始错误：{e}"
        ) from e
