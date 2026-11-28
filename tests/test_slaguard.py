"""Unit tests for apps/slaguard.py and apps/alertrouter.py."""
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from apps.alertrouter import build as build_router  # noqa: E402
from apps.slaguard import SlaGuardApp, build  # noqa: E402
from lib.bus import MemoryBus  # noqa: E402
from lib.config import load_config  # noqa: E402
from lib.sim import MIN_MS, SimClock, default_sim_start_ms, iso_utc  # noqa: E402

START = default_sim_start_ms(18.0, 1_800_000_000_000)
KORA = (12.9352, 77.6245)
FAR = (12.9116, 77.6446)   # hub, ~3.3 km from Koramangala 5th Block


class Harness:
    def __init__(self):
        self.wall = [5_000_000]
        self.clock = SimClock(4, start_sim_ms=START, wall_fn=lambda: self.wall[0])
        self.bus = MemoryBus("t")
        self.sub = self.bus.subscribe(["alerts.raw"], "t.test")
        self.app = SlaGuardApp(load_config({"BUS": "memory"}), clock=self.clock,
                               wall_fn=lambda: self.wall[0])
        self.app.attach(self.bus)

    def sim(self):
        return self.clock.now_ms()

    def alerts(self):
        return [m for _, m in self.sub.poll(0)]

    def fleet(self, van, lat, lon, status="driving", speed=18.0):
        self.app.on_message("fleet.state", {"vanId": van, "lat": lat, "lon": lon,
                                            "status": status, "speedKmh": speed,
                                            "simTs": iso_utc(self.sim()),
                                            "trace": [{"stage": "gen", "ts_ms": self.wall[0]}]})

    def plan(self, van, stops, decision=None, version=1):
        self.app.on_message("dispatch.plan", {
            "vanId": van, "planVersion": version, "simTs": iso_utc(self.sim()),
            "decision": decision, "stops": stops,
            "trace": [{"stage": "gen", "ts_ms": self.wall[0]},
                      {"stage": "dispatcher", "ts_ms": self.wall[0]}]})


def stop(oid, lat, lon, promise_ms, area="Koramangala 5th Block"):
    return {"orderId": oid, "lat": lat, "lon": lon, "area": area,
            "promiseBy": iso_utc(promise_ms), "serviceMin": 3}


def test_critical_then_breach_avoided_after_replan():
    h = Harness()
    h.fleet("VAN-03", *FAR)
    promise = h.sim() + 5 * MIN_MS          # ~3.3 km away: hopeless in 5 min
    h.plan("VAN-03", [stop("ORD-1", *KORA, promise)])
    a = h.alerts()
    assert len(a) == 1
    al = a[0]
    assert al["kind"] == "sla_risk" and al["severity"] == "critical"
    assert al["orderId"] == "ORD-1" and al["vanId"] == "VAN-03" and al["riskPct"] >= 70
    assert al["message"].startswith("ORD-1 (Koramangala 5th Block)") and "% risk" in al["message"]
    assert al["predictedLateMin"] > 0 and al["source"] == "slaguard"
    assert al["trace"][-1]["stage"] == "slaguard" and al["alertId"].startswith("ALR-")
    # hysteresis: re-evaluating does not repeat the alert
    h.app.on_tick(h.wall[0])
    h.app.on_tick(h.wall[0])
    assert h.alerts() == []
    # dispatcher moves the order to a van right next to it
    h.fleet("VAN-06", KORA[0] - 0.001, KORA[1])
    h.plan("VAN-03", [], version=2)
    h.plan("VAN-06", [stop("ORD-1", *KORA, promise)],
           decision={"action": "move", "orderId": "ORD-1", "fromVan": "VAN-03", "toVan": "VAN-06"})
    a = h.alerts()
    assert [x["kind"] for x in a] == ["breach_avoided"]
    assert a[0]["severity"] == "info" and a[0]["riskBefore"] >= 70 and a[0]["riskAfter"] < 30
    assert "back on track" in a[0]["message"]


def test_risk_dropping_without_plan_change_is_silent():
    h = Harness()
    h.fleet("VAN-01", *FAR)
    promise = h.sim() + 5 * MIN_MS
    h.plan("VAN-01", [stop("O", *KORA, promise)])
    assert [x["severity"] for x in h.alerts()] == ["critical"]
    h.fleet("VAN-01", KORA[0] - 0.001, KORA[1])   # van simply got there
    h.app.on_tick(h.wall[0])
    assert h.alerts() == []


def test_warning_band():
    h = Harness()
    h.fleet("VAN-01", *FAR)
    # find a promise that lands in the 40..70% band
    from lib.eta import eta_walk
    e = eta_walk(FAR[0], FAR[1], [{"orderId": "W", "lat": KORA[0], "lon": KORA[1]}], h.sim())[0]
    h.plan("VAN-01", [stop("W", *KORA, e.eta_ms + int(0.5 * MIN_MS))])
    a = h.alerts()
    assert len(a) == 1 and a[0]["severity"] == "warning" and 40 <= a[0]["riskPct"] < 70
    assert "slack down to" in a[0]["message"]


def test_late_delivered_breakdown_and_stalled():
    h = Harness()
    h.fleet("VAN-02", *FAR)
    promise = h.sim() + 60 * MIN_MS
    h.plan("VAN-02", [stop("L", *KORA, promise)])
    h.alerts()
    h.app.on_message("orders.raw", {"type": "delivered", "orderId": "L", "vanId": "VAN-02",
                                    "simTs": iso_utc(promise + 9 * MIN_MS)})
    a = h.alerts()
    assert len(a) == 1 and a[0]["kind"] == "late_delivered"
    assert a[0]["predictedLateMin"] == 9.0 and "9 min late by VAN-02" in a[0]["message"]
    assert "L" not in h.app.orders

    h.app.on_message("traffic.raw", {"kind": "breakdown", "eventId": "BRK-9", "vanId": "VAN-02",
                                     "zoneId": "VAN", "durationMin": 10,
                                     "simTs": iso_utc(h.sim())})
    a = h.alerts()
    assert len(a) == 1 and a[0]["kind"] == "breakdown" and a[0]["severity"] == "critical"
    assert "VAN-02 broke down" in a[0]["message"] and "10 min" in a[0]["message"]

    h.fleet("VAN-05", *KORA, status="driving", speed=0.5)
    h.wall[0] += 46_000                       # 184 sim-s > 3 sim-min
    h.fleet("VAN-05", *KORA, status="driving", speed=0.5)
    a = h.alerts()
    assert len(a) == 1 and a[0]["kind"] == "stalled" and a[0]["vanId"] == "VAN-05"
    h.wall[0] += 10_000
    h.fleet("VAN-05", *KORA, status="driving", speed=0.5)
    assert h.alerts() == []                   # once per stall episode


def test_bad_input_is_skipped():
    h = Harness()
    for topic, msg in [("dispatch.plan", {"vanId": "V", "stops": "x"}),
                       ("dispatch.plan", {"vanId": "V", "stops": [{"orderId": 3}, {"lat": 1}]}),
                       ("fleet.state", {"vanId": None}),
                       ("traffic.raw", {"kind": "breakdown"}),
                       ("orders.raw", {"type": "delivered"})]:
        h.app.on_message(topic, msg)
    h.app.on_tick(h.wall[0])
    assert h.alerts() == []


def test_build_and_alertrouter():
    app, ins, outs, _ = build(load_config({"BUS": "memory"}))
    assert set(ins) == {"fleet.state", "dispatch.plan", "traffic.raw", "orders.raw"}
    assert outs == ["alerts.raw"]

    bus = MemoryBus("t")
    sub = bus.subscribe(["alerts.critical", "alerts.info"], "t.r")
    router, rin, rout, _ = build_router(load_config({"BUS": "memory"}))
    router.attach(bus)
    assert rin == ["alerts.raw"] and rout == ["alerts.critical", "alerts.info"]
    router.on_message("alerts.raw", {"alertId": "A1", "severity": "critical"})
    router.on_message("alerts.raw", {"alertId": "A2", "severity": "warning"})
    router.on_message("alerts.raw", {"alertId": "A3", "severity": "info"})
    router.on_message("alerts.raw", {"severity": "critical"})  # no id: skipped
    got = [(t, m["alertId"]) for t, m in sub.poll(0)]
    assert got == [("alerts.critical", "A1"), ("alerts.info", "A2"), ("alerts.info", "A3")]
