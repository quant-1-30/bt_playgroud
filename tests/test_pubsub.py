from __future__ import annotations

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from xtp_service.transport.pubsub import BroadcastHub, Subscriber, Broadcaster  # noqa: E402


async def test_broadcast_hub_subscribe_publish():
    hub = BroadcastHub(maxsize=10)
    sub = hub.subscribe(b"client1", b"req1")
    await hub.publish({"event": "test", "data": 1})
    frame = await asyncio.wait_for(sub.queue.get(), timeout=1.0)
    assert frame == {"event": "test", "data": 1}


async def test_broadcast_hub_multi_subscriber():
    hub = BroadcastHub(maxsize=10)
    sub1 = hub.subscribe(b"c1", b"r1")
    sub2 = hub.subscribe(b"c2", b"r2")
    await hub.publish({"event": "ping"})
    f1 = await asyncio.wait_for(sub1.queue.get(), timeout=1.0)
    f2 = await asyncio.wait_for(sub2.queue.get(), timeout=1.0)
    assert f1 == {"event": "ping"}
    assert f2 == {"event": "ping"}


async def test_broadcast_hub_drop_oldest_on_full():
    hub = BroadcastHub(maxsize=2, drop_policy="drop_oldest")
    sub = hub.subscribe(b"c1", b"r1")
    # Fill queue to capacity + 1 overflow
    await hub.publish({"i": 1})
    await hub.publish({"i": 2})
    dropped = await hub.publish({"i": 3})
    assert dropped >= 1
    # Should have the latest 2 frames
    f1 = await asyncio.wait_for(sub.queue.get(), timeout=1.0)
    f2 = await asyncio.wait_for(sub.queue.get(), timeout=1.0)
    assert f1["i"] == 2
    assert f2["i"] == 3


async def test_broadcast_hub_unsubscribe_stops_delivery():
    hub = BroadcastHub(maxsize=10)
    sub = hub.subscribe(b"c1", b"r1")
    hub.unsubscribe(sub)
    assert not sub.alive
    await hub.publish({"event": "should_not_deliver"})
    assert sub.queue.empty()
    assert hub.subscriber_count == 0


async def test_broadcaster_run_sends_frames_with_identity():
    hub = BroadcastHub(maxsize=10)
    sub = hub.subscribe(b"client-identity", b"req-id")

    source_q: asyncio.Queue = asyncio.Queue()
    sent_frames = []

    class FakeSocket:
        async def send_multipart(self, frames):
            sent_frames.append(frames)

    bc = Broadcaster(source_q, hub, FakeSocket(), "test")
    task = asyncio.create_task(bc.run())
    await asyncio.sleep(0.05)

    await source_q.put({"event": "onOrderEvent", "data": {"price": 10.5}})
    await asyncio.sleep(0.1)

    await bc.stop()
    try:
        await task
    except asyncio.CancelledError:
        pass

    assert len(sent_frames) == 1
    frames = sent_frames[0]
    assert frames[0] == b"client-identity"
    assert frames[1] == b"req-id"
    assert len(frames[2]) > 0  # encoded body


async def test_broadcaster_pumps_are_per_subscriber_no_head_of_line_block():
    """A stuck subscriber must not block delivery to other subscribers."""
    hub = BroadcastHub(maxsize=100)

    class SelectiveSocket:
        def __init__(self):
            self.sent: list[tuple[bytes, bytes]] = []
            self._block_for: bytes | None = None
            self._gate = asyncio.Event()
            self._gate.set()

        def block(self, identity: bytes) -> None:
            self._block_for = identity
            self._gate.clear()

        def release(self) -> None:
            self._block_for = None
            self._gate.set()

        async def send_multipart(self, frames):
            if frames[0] == self._block_for:
                await self._gate.wait()
            self.sent.append((frames[0], frames[1]))

    sub_slow = hub.subscribe(b"slow", b"r1")
    sub_fast = hub.subscribe(b"fast", b"r2")
    sock = SelectiveSocket()
    bc = Broadcaster(asyncio.Queue(), hub, sock, "test")
    task = asyncio.create_task(bc.run())
    await asyncio.sleep(0.05)

    sock.block(b"slow")  # slow subscriber's send now blocks forever
    await bc.source_queue.put({"event": "e1"})
    await bc.source_queue.put({"event": "e2"})
    await asyncio.sleep(0.15)

    # fast subscriber got both frames even though slow is stuck
    fast_ids = [rid for ident, rid in sock.sent if ident == b"fast"]
    assert fast_ids == [b"r2", b"r2"], f"fast subscriber starved: {fast_ids}"

    sock.release()
    await asyncio.sleep(0.1)
    slow_ids = [rid for ident, rid in sock.sent if ident == b"slow"]
    assert slow_ids == [b"r1", b"r1"], f"slow subscriber missed frames: {slow_ids}"

    await bc.stop()
    try:
        await task
    except asyncio.CancelledError:
        pass


async def test_broadcaster_same_identity_multiple_subscriptions():
    """一个 DEALER identity 可同时持有多个订阅(req_id 不同),每个都应有独立 pump。"""
    hub = BroadcastHub(maxsize=10)
    hub.subscribe(b"same-id", b"req-1")
    hub.subscribe(b"same-id", b"req-2")

    sent = []

    class FakeSocket:
        async def send_multipart(self, frames):
            sent.append((frames[0], frames[1]))

    bc = Broadcaster(asyncio.Queue(), hub, FakeSocket(), "test")
    task = asyncio.create_task(bc.run())
    await asyncio.sleep(0.05)

    await bc.source_queue.put({"event": "e1"})
    await asyncio.sleep(0.1)

    assert sorted(rid for _, rid in sent) == [b"req-1", b"req-2"]

    await bc.stop()
    try:
        await task
    except asyncio.CancelledError:
        pass


async def test_broadcaster_send_future_failure_unsubscribes():
    """回归: zmq.asyncio.Socket.send_multipart 返回 Future (非 coroutine), 失败时必须
    await 以捕获异常并退订, 否则变成 "Future exception was never retrieved" 未捕获异常。"""
    hub = BroadcastHub(maxsize=10)
    sub = hub.subscribe(b"dead-client", b"req-id")

    class FutureSocket:
        def send_multipart(self, frames):  # 同步返回 Future, 模拟 zmq.asyncio 行为
            fut = asyncio.get_running_loop().create_future()
            fut.set_exception(RuntimeError("Host unreachable"))
            return fut

    bc = Broadcaster(asyncio.Queue(), hub, FutureSocket(), "test")
    task = asyncio.create_task(bc.run())
    await asyncio.sleep(0.05)
    await bc.source_queue.put({"event": "e1"})
    await asyncio.sleep(0.15)

    # 发送失败 → 死客户端应被正常退订 (而非未捕获 Future 异常)
    assert sub.alive is False
    assert len(hub._subscribers) == 0

    await bc.stop()
    try:
        await task
    except asyncio.CancelledError:
        pass
