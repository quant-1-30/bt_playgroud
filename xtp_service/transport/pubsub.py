from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from typing import Optional

log = logging.getLogger(__name__)


@dataclass
class Subscriber:
    identity: bytes          # client ROUTER identity
    req_id: bytes            # req_id for route
    queue: asyncio.Queue     # maxsize=HWM
    alive: bool = True


class BroadcastHub:
    """
    a. event_source hub and Subscriber
    b. put to hub and fan-out Subscriber.queue
    Queue.Full
      - "drop_oldest"
      - "block"
    """

    def __init__(self, maxsize: int = 4096, drop_policy: str = "drop_oldest") -> None:
        self.maxsize = maxsize
        self.drop_policy = drop_policy
        self._subscribers: list[Subscriber] = []
        self._dropped_count: int = 0

    def subscribe(self, identity: bytes, req_id: bytes) -> Subscriber:
        sub = Subscriber(
            identity=identity,
            req_id=req_id,
            queue=asyncio.Queue(maxsize=self.maxsize),
        )
        self._subscribers.append(sub)
        log.info("Subscriber added: identity=%s, total=%d", identity[:16], len(self._subscribers))
        return sub

    def unsubscribe(self, sub: Subscriber) -> None:
        sub.alive = False
        if sub in self._subscribers:
            self._subscribers.remove(sub)
        log.info("Subscriber removed: identity=%s, total=%d", sub.identity[:16], len(self._subscribers))

    def unsubscribe_all(self) -> None:
        for sub in list(self._subscribers):
            sub.alive = False
        self._subscribers.clear()

    @property
    def subscriber_count(self) -> int:
        return len(self._subscribers)

    @property
    def dropped_count(self) -> int:
        return self._dropped_count

    def _put_drop_oldest(self, q: asyncio.Queue, frame: Any) -> bool:
        """
        nowait is sync method 
        Returns:
            bool: 
        """
        dropped = False
        while True:
            try:
                q.put_nowait(frame)
                return dropped
            except asyncio.QueueFull:
                try:
                    q.get_nowait()
                    dropped = True  
                except asyncio.QueueEmpty:
                    pass  

    async def publish(self, frame: dict) -> int:
        dropped = 0
        for sub in list(self._subscribers):
            if not sub.alive:
                continue

            if self.drop_policy == "drop_oldest":
                if self._put_drop_oldest(sub.queue, frame):
                    dropped += 1
            else:
                await sub.queue.put(frame)

        self._dropped_count += dropped
        return dropped

    def publish_nowait(self, frame: dict) -> int:
        dropped = 0
        for sub in list(self._subscribers):
            if not sub.alive:
                continue

            try:
                sub.queue.put_nowait(frame)
            except asyncio.QueueFull:
                if self.drop_policy == "drop_oldest":
                    if self._put_drop_oldest(sub.queue, frame):
                        dropped += 1
                else:
                    dropped += 1  

        self._dropped_count += dropped
        return dropped


class Broadcaster:
    """
      frame[identity, req_id, body] 
      broadcaster = Broadcaster(trader_event_queue, hub, pub_socket, "trader")
      task = asyncio.create_task(broadcaster.run())
      await broadcaster.stop()

    Fan-out is decoupled from per-subscriber send: ``run()`` only publishes to
    the hub (where ``maxsize``/``drop_policy`` actually apply), while one pump
    coroutine per subscriber drains its queue and sends. This prevents a single
    slow/stuck client from blocking delivery to every other subscriber
    (head-of-line blocking) and lets the hub's bounded queue + drop policy
    provide real backpressure / loss accounting.
    """

    def __init__(
        self,
        source_queue: asyncio.Queue,
        hub: BroadcastHub,
        send_socket,
        log_name: str = "broadcaster",
    ) -> None:
        self.source_queue = source_queue
        self.hub = hub
        self.send_socket = send_socket
        self.log_name = log_name
        self._task: Optional[asyncio.Task] = None
        self._running = False
        self._pumps: dict[tuple[bytes, bytes], asyncio.Task] = {}

    @staticmethod
    def _sub_key(sub: Subscriber) -> tuple[bytes, bytes]:
        # keyed by (identity, req_id) so a client can hold several concurrent
        # subscriptions over the same DEALER identity
        return (sub.identity, sub.req_id)

    async def _send_frames(self, frames: list[bytes]) -> None:
        sock = self.send_socket() if callable(self.send_socket) else self.send_socket
        if sock is None:
            return
        res = sock.send_multipart(frames)
        if asyncio.iscoroutine(res):
            await res

    async def _pump_subscriber(self, sub: Subscriber) -> None:
        from xtp_service.protocol import encode_response
        while self._running and sub.alive:
            try:
                item = await sub.queue.get()
            except asyncio.CancelledError:
                break
            body = encode_response(result=item)
            try:
                await self._send_frames([sub.identity, sub.req_id, body])
            except Exception as e:
                log.warning("%s broadcaster: send failed to %s, unsubscribing: %s",
                            self.log_name, sub.identity[:16], e)
                self.hub.unsubscribe(sub)
                break
        self._pumps.pop(self._sub_key(sub), None)

    def _reconcile_pumps(self) -> None:
        """Start a pump for each live subscriber and cancel pumps whose subscriber is gone."""
        active = {self._sub_key(sub) for sub in self.hub._subscribers if sub.alive}
        for key in list(self._pumps.keys()):
            if key not in active:
                task = self._pumps.pop(key, None)
                if task and not task.done():
                    task.cancel()
        for sub in self.hub._subscribers:
            key = self._sub_key(sub)
            if sub.alive and key not in self._pumps:
                self._pumps[key] = asyncio.create_task(self._pump_subscriber(sub))

    async def run(self) -> None:
        self._running = True
        log.info("%s broadcaster started", self.log_name)

        while self._running:
            try:
                frame = await self.source_queue.get()
                if frame is None:
                    break
                self._reconcile_pumps()
                await self.hub.publish(frame)
            except asyncio.CancelledError:
                break
            except Exception as e:
                log.warning("%s broadcaster error: %s", self.log_name, e)

        for task in list(self._pumps.values()):
            if not task.done():
                task.cancel()
        self._pumps.clear()
        log.info("%s broadcaster stopped", self.log_name)

    def start(self) -> asyncio.Task:
        self._task = asyncio.get_running_loop().create_task(self.run())
        return self._task

    async def stop(self) -> None:
        self._running = False
        try:
            self.source_queue.put_nowait(None)
        except asyncio.QueueFull:
            pass
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        for task in list(self._pumps.values()):
            if not task.done():
                task.cancel()
        self._pumps.clear()
        self.hub.unsubscribe_all()
