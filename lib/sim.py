"""Simulation time, timestamps and seeded randomness.

Sim time is epoch milliseconds (UTC) that run SIM_SPEED times faster than wall time.
`gen` is the time leader: it stamps `simTs` on every message. Other processes keep
their own SimClock and call `clock.observe(sim_ms)` with incoming `simTs` values so
all containers agree on "now" without sharing state.
"""
from __future__ import annotations

import math
import random
import time
import zlib
from datetime import datetime, timedelta, timezone
from typing import Callable, Optional

IST = timezone(timedelta(hours=5, minutes=30))
MIN_MS = 60_000


def wall_ms() -> int:
    return int(time.time() * 1000)


def iso_utc(ms: Optional[float]) -> str:
    """Epoch ms -> '2026-11-28T12:30:00.000Z'."""
    if ms is None:
        ms = wall_ms()
    dt = datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def parse_iso_ms(value) -> Optional[int]:
    """ISO-8601 string (or epoch ms number) -> epoch ms; None if unparseable.
    Naive timestamps are treated as UTC."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return int(value) if math.isfinite(value) else None
    try:
        s = str(value).strip()
        if s.endswith(("Z", "z")):
            s = s[:-1] + "+00:00"
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)
    except (ValueError, TypeError, OverflowError):
        return None


def default_sim_start_ms(start_hour_ist: float = 18.0, now_ms: Optional[int] = None) -> int:
    """Today's date (IST) at `start_hour_ist` local time, as epoch ms.
    Default 18:00 = evening delivery peak, well clear of the 22:00 night regime."""
    now = datetime.fromtimestamp((now_ms or wall_ms()) / 1000.0, tz=IST)
    midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)
    return int((midnight + timedelta(hours=start_hour_ist)).timestamp() * 1000)


class SimClock:
    """sim_ms = anchor_sim + (wall - anchor_wall) * speed."""

    def __init__(self, speed: float = 4.0, start_sim_ms: Optional[int] = None,
                 start_hour_ist: float = 18.0,
                 wall_fn: Callable[[], int] = wall_ms) -> None:
        self.speed = float(speed) if speed and speed > 0 else 1.0
        self._wall = wall_fn
        self._anchor_wall = wall_fn()
        self._anchor_sim = (int(start_sim_ms) if start_sim_ms is not None
                            else default_sim_start_ms(start_hour_ist, self._anchor_wall))
        self.synced = start_sim_ms is not None  # True once anchored to a real source

    def now_ms(self) -> int:
        return int(self._anchor_sim + (self._wall() - self._anchor_wall) * self.speed)

    def now_iso(self) -> str:
        return iso_utc(self.now_ms())

    def wall_to_sim(self, wall: int) -> int:
        return int(self._anchor_sim + (wall - self._anchor_wall) * self.speed)

    def sim_to_wall(self, sim: int) -> int:
        return int(self._anchor_wall + (sim - self._anchor_sim) / self.speed)

    def set_sim(self, sim_ms: int) -> None:
        """Hard re-anchor: sim time is `sim_ms` right now."""
        self._anchor_wall = self._wall()
        self._anchor_sim = int(sim_ms)
        self.synced = True

    def observe(self, sim_value, tolerance_ms: Optional[int] = None) -> bool:
        """Follower sync from an incoming `simTs` (ISO string or ms).

        The first observation always anchors. Later ones only re-anchor when the
        drift exceeds `tolerance_ms` (default: 2 wall seconds worth of sim time),
        so normal pipeline latency does not make the clock jitter backwards.
        Returns True if the clock was adjusted.
        """
        sim_ms = parse_iso_ms(sim_value)
        if sim_ms is None:
            return False
        if tolerance_ms is None:
            tolerance_ms = int(2000 * self.speed)
        if not self.synced or abs(sim_ms - self.now_ms()) > tolerance_ms:
            self.set_sim(sim_ms)
            return True
        return False

    def hour_ist(self, sim_ms: Optional[int] = None) -> float:
        return sim_hour_ist(self.now_ms() if sim_ms is None else sim_ms)


def sim_hour_ist(sim_ms: int) -> float:
    """Local (IST) hour of day as a float 0..24."""
    dt = datetime.fromtimestamp(sim_ms / 1000.0, tz=IST)
    return dt.hour + dt.minute / 60.0 + dt.second / 3600.0


def make_rng(seed: int, *stream) -> random.Random:
    """Independent, reproducible RNG per (seed, stream...) — e.g. make_rng(42, 'orders').
    Uses crc32 rather than hash() so it is stable across processes."""
    tag = ":".join([str(seed)] + [str(s) for s in stream])
    return random.Random(zlib.crc32(tag.encode("utf-8")))


def poisson(rng: random.Random, lam: float) -> int:
    """Poisson sample (Knuth for small lambda, normal approximation above 30)."""
    if lam <= 0:
        return 0
    if lam > 30:
        return max(0, int(round(rng.gauss(lam, math.sqrt(lam)))))
    limit, k, p = math.exp(-lam), 0, 1.0
    while True:
        p *= rng.random()
        if p <= limit:
            return k
        k += 1


def stamp(msg: dict, clock: Optional[SimClock] = None, sim_ms: Optional[int] = None) -> dict:
    """Fill the common envelope: "v":1, "ts" (wall ISO) and "simTs" (sim ISO).
    Existing values are kept. Returns msg (mutated)."""
    msg.setdefault("v", 1)
    msg.setdefault("ts", iso_utc(wall_ms()))
    if "simTs" not in msg:
        if sim_ms is None and clock is not None:
            sim_ms = clock.now_ms()
        if sim_ms is not None:
            msg["simTs"] = iso_utc(sim_ms)
    msg.setdefault("trace", [])
    return msg
