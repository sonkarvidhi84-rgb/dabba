"""Message bus abstraction + the common app loop.

Two implementations share one interface:

* `MemoryBus`  - in-process, thread-safe fan-out. Used by scripts/dev_all.py to run
                 every role in threads of a single process, and by tests.
* `KafkaBus`   - kafka-python (lib/kafka_bus.py), one container per role on Condense.

Apps never talk to Kafka directly. They are objects with
`on_message(topic, msg)` and `on_tick(now_ms)` driven by `run_app()`.

Topic names passed to the bus are SHORT names ("gps.raw"); the bus applies
TOPIC_PREFIX. Subscriptions yield `(short_topic, value_dict)`.
"""
from __future__ import annotations

import collections
import json
import logging
import queue
import signal
import threading
import time
from typing import Callable, Iterable, Iterator, Optional

from lib.config import Config, prefixed

log = logging.getLogger("dabba.bus")

Message = tuple[str, dict]

MAX_BATCH = 500           # max messages handed to the app per poll
HISTORY_PER_TOPIC = 20000  # MemoryBus retention for from_beginning replays
MAX_POLL_WAIT_MS = 500     # run_app never blocks longer than this between stop checks


class Subscription:
    """A consumer handle. Iterate it (blocking) or call `poll()` (with timeout)."""

    def poll(self, timeout_ms: int) -> list[Message]:  # pragma: no cover - interface
        raise NotImplementedError

    def close(self) -> None:  # pragma: no cover - interface
        pass

    def __iter__(self) -> Iterator[Message]:
        while True:
            for item in self.poll(1000):
                yield item


class Bus:
    """Interface. `poll()` reads from the most recent subscription of this bus
    (convenient for single-app processes); multi-app processes should keep the
    Subscription returned by `subscribe()` and poll it directly."""

    def __init__(self) -> None:
        self._last_sub: Optional[Subscription] = None

    def publish(self, topic_name: str, key: str, value: dict) -> None:  # pragma: no cover
        raise NotImplementedError

    def subscribe(self, topic_names: list[str], group: str,
                  from_beginning: bool = False) -> Subscription:  # pragma: no cover
        raise NotImplementedError

    def poll(self, timeout_ms: int) -> list[Message]:
        if self._last_sub is None:
            time.sleep(max(0, timeout_ms) / 1000.0)
            return []
        return self._last_sub.poll(timeout_ms)

    def flush(self) -> None:
        pass

    def close(self) -> None:
        pass


# --------------------------------------------------------------------------
# In-memory bus
# --------------------------------------------------------------------------
class _MemGroup:
    """One consumer group: a queue that receives every message on its topics.
    Several Subscriptions with the same group share the queue (load-sharing,
    like Kafka consumers in one group)."""

    def __init__(self) -> None:
        self.topics: set[str] = set()
        self.queue: "queue.Queue[Message]" = queue.Queue()


class _MemSubscription(Subscription):
    def __init__(self, bus: "MemoryBus", group: str, q: "queue.Queue[Message]") -> None:
        self._bus = bus
        self.group = group
        self._q = q
        self._closed = False

    def poll(self, timeout_ms: int) -> list[Message]:
        if self._closed:
            return []
        out: list[Message] = []
        try:
            out.append(self._q.get(timeout=max(0.0, timeout_ms / 1000.0)))
        except queue.Empty:
            return out
        while len(out) < MAX_BATCH:
            try:
                out.append(self._q.get_nowait())
            except queue.Empty:
                break
        return out

    def close(self) -> None:
        self._closed = True


class MemoryBus(Bus):
    """Thread-safe in-process bus.

    Every consumer *group* gets its own queue with all messages published on its
    topics after it subscribed. `from_beginning=True` first replays the retained
    history of those topics. Values are deep-copied through JSON on publish, so
    publishers and consumers never share mutable dicts and non-JSON values are
    rejected exactly like on Kafka.
    """

    def __init__(self, topic_prefix: str = "vidhi",
                 history_per_topic: int = HISTORY_PER_TOPIC) -> None:
        super().__init__()
        self.prefix = topic_prefix
        self._lock = threading.Lock()
        self._groups: dict[str, _MemGroup] = {}
        self._history: dict[str, collections.deque] = collections.defaultdict(
            lambda: collections.deque(maxlen=history_per_topic))
        self.published = 0  # simple counter for tests / stats

    def _full(self, name: str) -> str:
        return prefixed(self.prefix, name)

    def _short(self, full: str) -> str:
        pre = f"{self.prefix}." if self.prefix else ""
        return full[len(pre):] if pre and full.startswith(pre) else full

    def publish(self, topic_name: str, key: str, value: dict) -> None:
        try:
            payload = json.loads(json.dumps(value))
        except (TypeError, ValueError) as exc:
            log.error("dropping non-JSON message on %s key=%s: %s", topic_name, key, exc)
            return
        full = self._full(topic_name)
        short = self._short(full)
        with self._lock:
            self._history[full].append(payload)
            self.published += 1
            for grp in self._groups.values():
                if full in grp.topics:
                    # each group gets its own copy so consumers can mutate freely
                    grp.queue.put((short, json.loads(json.dumps(payload))))

    def subscribe(self, topic_names: list[str], group: str,
                  from_beginning: bool = False) -> Subscription:
        fulls = [self._full(t) for t in topic_names]
        with self._lock:
            grp = self._groups.setdefault(group, _MemGroup())
            new = [t for t in fulls if t not in grp.topics]
            grp.topics.update(new)
            if from_beginning:
                for full in new:
                    short = self._short(full)
                    for payload in self._history.get(full, ()):
                        grp.queue.put((short, json.loads(json.dumps(payload))))
        sub = _MemSubscription(self, group, grp.queue)
        self._last_sub = sub
        return sub

    def history(self, topic_name: str) -> list[dict]:
        """Copy of retained messages on a topic (tests / debugging)."""
        with self._lock:
            return [json.loads(json.dumps(p))
                    for p in self._history.get(self._full(topic_name), ())]


# --------------------------------------------------------------------------
# Factory
# --------------------------------------------------------------------------
_shared_memory_bus: Optional[MemoryBus] = None
_shared_lock = threading.Lock()


def shared_memory_bus(topic_prefix: str = "vidhi") -> MemoryBus:
    """Process-wide MemoryBus singleton so all roles in dev_all.py meet on one bus."""
    global _shared_memory_bus
    with _shared_lock:
        if _shared_memory_bus is None:
            _shared_memory_bus = MemoryBus(topic_prefix)
        return _shared_memory_bus


def make_bus(cfg: Config) -> Bus:
    """BUS=memory -> process-wide MemoryBus, BUS=kafka -> KafkaBus (lazy import)."""
    if cfg.bus == "memory":
        return shared_memory_bus(cfg.topic_prefix)
    from lib.kafka_bus import KafkaBus  # imported lazily: memory mode needs no broker
    return KafkaBus(cfg)


# --------------------------------------------------------------------------
# App loop
# --------------------------------------------------------------------------
def now_wall_ms() -> int:
    return int(time.time() * 1000)


def _install_signal_handlers(stop: threading.Event) -> None:
    """SIGTERM/SIGINT -> stop flag (only possible from the main thread)."""
    if threading.current_thread() is not threading.main_thread():
        return

    def _handler(signum, _frame):
        log.info("received signal %s, shutting down", signum)
        stop.set()

    for sig in (getattr(signal, "SIGTERM", None), getattr(signal, "SIGINT", None)):
        if sig is None:
            continue
        try:
            signal.signal(sig, _handler)
        except (ValueError, OSError):  # pragma: no cover - platform specific
            pass


def run_app(app, bus: Bus, in_topics: Iterable[str], group: str, tick_ms: int = 1000,
            from_beginning: bool = False, stop_event: Optional[threading.Event] = None,
            clock: Callable[[], int] = now_wall_ms) -> None:
    """Drive `app` until stopped.

    * polls the subscription with a timeout no longer than the time to the next tick
    * calls `app.on_message(short_topic, msg)` per message; exceptions are logged
      and the message skipped (one bad message never kills the app)
    * calls `app.on_tick(now_ms)` (wall epoch ms) at least every `tick_ms`
    * optional hooks: `app.on_start(now_ms)` before the loop, `app.on_stop()` after
    * stops on `stop_event`, SIGTERM or KeyboardInterrupt; always flushes the bus
    """
    stop = stop_event or threading.Event()
    _install_signal_handlers(stop)
    topics = [t for t in in_topics if t]
    tick_ms = max(10, int(tick_ms or 1000))
    name = type(app).__name__
    sub = bus.subscribe(topics, group, from_beginning) if topics else None
    log.info("%s started: group=%s in=%s tick=%dms", name, group, topics or "-", tick_ms)

    hook = getattr(app, "on_start", None)
    if callable(hook):
        try:
            hook(clock())
        except Exception:
            log.exception("%s.on_start failed", name)

    next_tick = clock()
    errors = 0
    try:
        while not stop.is_set():
            # cap the wait so a stop request is noticed within ~0.5 s
            wait = max(0, min(next_tick - clock(), tick_ms, MAX_POLL_WAIT_MS))
            if sub is not None:
                try:
                    batch = sub.poll(int(wait))
                except Exception:
                    log.exception("%s poll failed; backing off", name)
                    stop.wait(1.0)
                    batch = []
            else:
                stop.wait(wait / 1000.0)
                batch = []

            for topic, msg in batch:
                if not isinstance(msg, dict):
                    log.warning("%s skipping non-object message on %s", name, topic)
                    continue
                try:
                    app.on_message(topic, msg)
                except Exception:
                    errors += 1
                    # log the first few with traceback, then rate-limit
                    if errors <= 5 or errors % 100 == 0:
                        log.exception("%s.on_message failed on %s (errors=%d)", name, topic, errors)

            now = clock()
            if now >= next_tick:
                try:
                    app.on_tick(now)
                except Exception:
                    log.exception("%s.on_tick failed", name)
                # schedule from now so a slow tick doesn't cause a burst of catch-up ticks
                next_tick = now + tick_ms
    except KeyboardInterrupt:
        log.info("%s interrupted", name)
    finally:
        hook = getattr(app, "on_stop", None)
        if callable(hook):
            try:
                hook()
            except Exception:
                log.exception("%s.on_stop failed", name)
        try:
            bus.flush()
        except Exception:
            log.exception("bus flush failed")
        if sub is not None:
            try:
                sub.close()
            except Exception:
                pass
        log.info("%s stopped", name)
