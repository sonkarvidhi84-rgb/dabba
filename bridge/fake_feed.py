"""Dev tool: a fake pipeline that emits contract-shaped bridge inputs.

Use it to work on the dashboard without running gen/fleetstate/dispatcher/slaguard:

    python -m bridge.fake_feed            # bridge + fake feed on http://localhost:8080
    python -m bridge.fake_feed --port 8090

It is NOT a simulation of the real algorithms: vans orbit the hub, plans and
decisions are synthetic, numbers only look plausible. It publishes on
lib.bus.MemoryBus when lib is importable, otherwise on the tiny MiniBus below.
Dashboard injections (POST /api/inject) are echoed back as traffic events.
"""
from __future__ import annotations

import argparse
import logging
import math
import queue
import random
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Iterator

from bridge.state import iso

HUB = (12.9116, 77.6446)
AREAS = [
    ("Koramangala 5th Block", 12.9352, 77.6245), ("HSR Sector 2", 12.9105, 77.6460),
    ("HSR Sector 7", 12.9081, 77.6362), ("BTM 2nd Stage", 12.9166, 77.6101),
    ("Bellandur", 12.9260, 77.6762), ("Agara", 12.9237, 77.6466),
    ("Koramangala 1st Block", 12.9279, 77.6271), ("Jakkasandra", 12.9205, 77.6330),
    ("Parangi Palya", 12.9147, 77.6500), ("Somasundarapalya", 12.9050, 77.6520),
]


class MiniBus:
    """Minimal thread-safe in-process bus (publish fan-out to every subscriber)."""

    def __init__(self) -> None:
        self._subs: list = []
        self._lock = threading.Lock()

    def publish(self, topic_name: str, key: str, value: dict) -> None:
        with self._lock:
            subs = list(self._subs)
        for topics, q in subs:
            if topic_name in topics:
                q.put((topic_name, value))

    def subscribe(self, topic_names, group: str, from_beginning: bool = False) -> Iterator[tuple]:
        q: queue.Queue = queue.Queue()
        with self._lock:
            self._subs.append((set(topic_names), q))
        while True:
            yield q.get()

    def poll(self, timeout_ms: int) -> list:
        return []


def _bus():
    try:
        from lib.bus import MemoryBus  # noqa: WPS433

        return MemoryBus()
    except Exception:
        return MiniBus()


class FakeFeed:
    """Publishes fleet.state (1 Hz/van), dispatch.plan, alerts, kpi.compare and scripted traffic."""

    def __init__(self, bus, sim_speed: float = 4.0, vans: int = 8, seed: int = 42) -> None:
        self.bus = bus
        self.speed = sim_speed
        self.rng = random.Random(seed)
        self.sim0 = datetime.now(timezone.utc).replace(hour=6, minute=30, second=0, microsecond=0)  # 12:00 IST
        self.wall0 = time.time()
        self.vans = [f"VAN-{i:02d}" for i in range(1, vans + 1)]
        self.phase = {v: self.rng.random() * 2 * math.pi for v in self.vans}
        self.radius = {v: 0.008 + self.rng.random() * 0.014 for v in self.vans}
        self.seq = 0
        self.order_no = 1000
        self.stops = {v: [self._new_stop() for _ in range(self.rng.randint(2, 4))] for v in self.vans}
        self.version = {v: 1 for v in self.vans}
        self.delivered = [40, 40]
        self.late = [2, 7]
        self.avoided = 3
        self.km = [120.0, 131.0]
        self.alert_no = 0
        self.decision_no = 0
        self._stop = threading.Event()

    def sim_now(self) -> datetime:
        return self.sim0 + timedelta(seconds=(time.time() - self.wall0) * self.speed)

    def _new_stop(self) -> dict:
        self.order_no += 1
        name, lat, lon = self.rng.choice(AREAS)
        express = self.rng.random() < 0.3
        return {"orderId": f"ORD-{self.order_no}", "area": name,
                "lat": lat + self.rng.uniform(-0.003, 0.003), "lon": lon + self.rng.uniform(-0.003, 0.003),
                "priority": "express" if express else "standard",
                "promiseOffset": self.rng.uniform(14, 28) if express else self.rng.uniform(25, 70),
                "serviceMin": 3}

    def _trace(self, *stages: str) -> list:
        t = int(time.time() * 1000)
        hops, offsets = [], {"gen": -420, "fleetstate": -300, "dispatcher": -120, "slaguard": -40}
        for s in stages:
            hops.append({"stage": s, "ts_ms": t + offsets.get(s, 0) + self.rng.randint(-15, 15)})
        return hops

    def _base(self, *stages: str) -> dict:
        return {"v": 1, "ts": iso(datetime.now(timezone.utc)), "simTs": iso(self.sim_now()), "trace": self._trace(*stages)}

    # ---------------------------------------------------------------- emitters
    def emit_fleet(self) -> None:
        t = time.time() - self.wall0
        for i, v in enumerate(self.vans):
            ang = self.phase[v] + t * 0.02 * (1 + i % 3 * 0.3)
            r = self.radius[v]
            lat, lon = HUB[0] + r * math.sin(ang), HUB[1] + r * 1.1 * math.cos(ang)
            heading = (math.degrees(math.atan2(math.cos(ang), -math.sin(ang) * 1.1)) + 360) % 360
            broke = v == "VAN-04" and 60 < (t % 240) < 100
            self.seq += 1
            self.bus.publish("fleet.state", v, dict(self._base("gen", "fleetstate"), vanId=v, lat=lat, lon=lon,
                             speedKmh=0.0 if broke else round(14 + self.rng.random() * 8, 1),
                             emaSpeedKmh=round(16 + self.rng.random() * 3, 1), headingDeg=round(heading),
                             status="breakdown" if broke else "driving", zoneId="HSR_S2",
                             trafficFactor=1.0, activeEvents=[], lastSeq=self.seq,
                             pipelineLatencyMs=self.rng.randint(250, 520)))

    def emit_plan(self, v: str, decision=None, reason="periodic") -> None:
        now = self.sim_now()
        stops, cursor = [], now
        for k, s in enumerate(self.stops[v], start=1):
            cursor += timedelta(minutes=self.rng.uniform(5, 11) + s["serviceMin"])
            s.setdefault("promise", now + timedelta(minutes=s["promiseOffset"]))
            slack = (s["promise"] - cursor).total_seconds() / 60
            risk = max(1, min(97, int(50 - slack * 6)))
            stops.append({"orderId": s["orderId"], "seq": k, "lat": s["lat"], "lon": s["lon"], "area": s["area"],
                          "eta": iso(cursor), "promiseBy": iso(s["promise"]), "slackMin": round(slack, 1),
                          "riskPct": risk, "priority": s["priority"]})
        naive = [{"orderId": s["orderId"], "lat": s["lat"], "lon": s["lon"]} for s in reversed(self.stops[v])]
        self.version[v] += 1
        self.bus.publish("dispatch.plan", v, dict(self._base("gen", "fleetstate", "dispatcher"), vanId=v,
                         planVersion=self.version[v], reason=reason, stops=stops,
                         routeKm=round(4 + len(stops) * 1.8, 1), naiveStops=naive, decision=decision))

    def emit_decision(self) -> None:
        a, b = self.rng.sample(self.vans, 2)
        if not self.stops[a]:
            return
        moved = self.stops[a].pop(self.rng.randrange(len(self.stops[a])))
        self.stops[b].insert(min(1, len(self.stops[b])), moved)
        before, after = self.rng.randint(72, 93), self.rng.randint(8, 25)
        delta = -round(self.rng.uniform(4, 14), 1)
        decision = {"action": "move", "orderId": moved["orderId"], "fromVan": a, "toVan": b, "deltaMin": delta,
                    "riskBefore": before, "riskAfter": after,
                    "explain": f"Moved {moved['orderId']} {a}→{b}: Silk Board jam (×0.3) adds "
                               f"{abs(delta) + 3:.0f} min on {a}; {b} detour +3.1 min, keeps 8 min slack"}
        self.emit_plan(a, decision, "reassign")
        self.emit_plan(b, decision, "reassign")
        self.avoided += 1
        self._alert("critical", "sla_risk", a, moved["orderId"], before,
                    f"{moved['orderId']} ({moved['area']}) 9 min late at current pace — {before}% risk")
        self._alert("info", "breach_avoided", b, moved["orderId"], after,
                    f"{moved['orderId']} back on promise after reassignment — {after}% risk")

    def _alert(self, severity, kind, van, order, risk, message) -> None:
        self.alert_no += 1
        topic = "alerts.critical" if severity == "critical" else "alerts.info"
        msg = dict(self._base("gen", "fleetstate", "dispatcher", "slaguard"), alertId=f"ALR-{self.alert_no:05d}",
                   severity=severity, kind=kind, vanId=van, orderId=order, riskPct=risk, predictedLateMin=9,
                   message=message, source="slaguard")
        self.bus.publish("alerts.raw", msg["alertId"], msg)
        self.bus.publish(topic, msg["alertId"], msg)   # duplicate on purpose: bridge must dedup

    def emit_kpi(self) -> None:
        for arm in (0, 1):
            self.delivered[arm] += self.rng.randint(0, 2)
            if self.rng.random() < (0.05 if arm == 0 else 0.25):
                self.late[arm] += 1
            self.km[arm] += self.rng.uniform(0.8, 1.6) * (1 if arm == 0 else 1.12)
        pct = [round(100 * (d - l) / max(1, d), 1) for d, l in zip(self.delivered, self.late)]
        active = sum(len(s) for s in self.stops.values())
        self.bus.publish("kpi.compare", "HSR-1", dict(self._base("dispatcher"), hubId="HSR-1",
                         dabba={"onTimePct": pct[0], "delivered": self.delivered[0], "late": self.late[0],
                                "activeOrders": active, "avgSlackMin": round(self.rng.uniform(7, 11), 1),
                                "km": round(self.km[0], 1)},
                         naive={"onTimePct": pct[1], "delivered": self.delivered[1], "late": self.late[1],
                                "km": round(self.km[1], 1)},
                         breachesAvoided=self.avoided, avoidedOrders=[], eventsPerSec=round(9 + self.rng.random() * 4, 1),
                         p50LatencyMs=self.rng.randint(320, 440),
                         caption="Same orders · same traffic · same travel model · seed 42"))

    def emit_jam(self) -> None:
        from bridge.server import zones_payload  # noqa: WPS433

        spots = zones_payload()["hotspots"]
        spot = next((z for z in spots if z["zoneId"] == "SILK_BOARD"), spots[0])
        now = self.sim_now()
        self.bus.publish("traffic.raw", "SILK_BOARD", dict(self._base("gen"), type="traffic", eventId=f"TRF-{self.seq}",
                         kind="jam", zoneId=spot["zoneId"], label=spot["label"], polygon=spot["polygon"], vanId=None,
                         speedFactor=0.3, durationMin=15, until=iso(now + timedelta(minutes=15)), source="scenario"))

    # --------------------------------------------------------------------- run
    def run(self) -> None:
        tick = 0
        for v in self.vans:
            self.emit_plan(v, reason="new_order")
        self.emit_kpi()
        while not self._stop.is_set():
            self.emit_fleet()
            if tick % 5 == 0:
                self.emit_kpi()
            if tick % 9 == 4:
                v = self.rng.choice(self.vans)
                if len(self.stops[v]) < 6:
                    self.stops[v].append(self._new_stop())
                self.emit_plan(v, reason="new_order")
            if tick % 11 == 7:
                self.emit_decision()
            if tick % 120 == 15:
                self.emit_jam()
            if tick % 13 == 3:   # occasional delivery keeps the plans moving
                v = self.rng.choice(self.vans)
                if len(self.stops[v]) > 1:
                    self.stops[v].pop(0)
                    self.emit_plan(v, reason="delivered")
            tick += 1
            self._stop.wait(1.0)

    def stop(self) -> None:
        self._stop.set()


def main() -> None:
    from bridge.server import start_bridge  # noqa: WPS433

    ap = argparse.ArgumentParser(description="Bridge + fake pipeline feed for dashboard development")
    ap.add_argument("--port", type=int, default=8080)
    ap.add_argument("--sim-speed", type=float, default=4.0)
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    bus = _bus()
    handle = start_bridge(bus, None, args.port)
    feed = FakeFeed(bus, sim_speed=args.sim_speed)
    print(f"fake feed running; open http://localhost:{args.port}  (Ctrl+C to stop)")
    try:
        feed.run()
    except KeyboardInterrupt:
        pass
    finally:
        feed.stop()
        handle.stop()


if __name__ == "__main__":
    main()
