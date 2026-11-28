"""Unit tests for apps/dispatcher.py (run: python -m pytest tests -q)."""
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from apps.dispatcher import (DispatcherApp, NaiveFleet, build, delivery_late_min,  # noqa: E402
                             event_phrase, parse_order, route_causes, short_label, van_ids)
from lib.bus import MemoryBus  # noqa: E402
from lib.config import load_config  # noqa: E402
from lib.sim import MIN_MS, SimClock, default_sim_start_ms, iso_utc  # noqa: E402
from lib.travel import TrafficState  # noqa: E402
from lib.zones import HUB_LAT, HUB_LON  # noqa: E402

START = default_sim_start_ms(18.0, 1_800_000_000_000)
KORA = (12.9352, 77.6245)      # Koramangala 5th Block
HSR_S3 = (12.9122, 77.6338)    # just east of Silk Board


class Harness:
    """Dispatcher on a MemoryBus with a controllable wall clock (sim speed 4)."""

    def __init__(self, vans: int = 3, **env):
        self.wall = [1_000_000]
        self.clock = SimClock(4, start_sim_ms=START, wall_fn=lambda: self.wall[0])
        cfg = load_config({"VAN_COUNT": str(vans), "BUS": "memory", **env})
        self.bus = MemoryBus("t")
        self.sub = self.bus.subscribe(["dispatch.plan", "kpi.compare"], "t.test")
        self.app = DispatcherApp(cfg, clock=self.clock, wall_fn=lambda: self.wall[0])
        self.app.attach(self.bus)

    def sim(self) -> int:
        return self.clock.now_ms()

    def advance(self, wall_ms: int) -> None:
        self.wall[0] += wall_ms

    def drain(self, topic: str = "dispatch.plan") -> list[dict]:
        out = [m for t, m in self.sub.poll(0) if t == topic]
        return out

    def fleet(self, van, lat, lon, status="driving", speed=18.0):
        self.app.on_message("fleet.state", {
            "v": 1, "vanId": van, "simTs": iso_utc(self.sim()), "lat": lat, "lon": lon,
            "status": status, "speedKmh": speed,
            "trace": [{"stage": "gen", "ts_ms": self.wall[0] - 300}]})

    def order(self, oid, lat, lon, promise_min=60, priority="standard", items=2, area="Area"):
        self.app.on_message("orders.raw", {
            "v": 1, "type": "order", "orderId": oid, "simTs": iso_utc(self.sim()),
            "drop": {"lat": lat, "lon": lon, "area": area}, "items": items,
            "priority": priority, "serviceMin": 3,
            "promiseBy": iso_utc(self.sim() + promise_min * MIN_MS),
            "trace": [{"stage": "gen", "ts_ms": self.wall[0] - 200}]})


def test_helpers():
    assert van_ids(3) == ["VAN-01", "VAN-02", "VAN-03"]
    assert short_label("Silk Board junction") == "Silk Board"
    assert short_label("Agara junction (ORR x Sarjapur Rd)") == "Agara"
    assert short_label("Sony World signal, Koramangala") == "Sony World"
    assert delivery_late_min({"simTs": iso_utc(START + 5 * MIN_MS)}, START) == 5.0
    assert delivery_late_min({"simTs": iso_utc(START)}, START + MIN_MS) == 0.0
    assert delivery_late_min({"onTime": False, "lateMin": 2.5}, None) == 2.5
    assert delivery_late_min({"onTime": True, "simTs": iso_utc(START + 9 * MIN_MS)}, START) == 0.0
    assert delivery_late_min({}, None) is None
    assert parse_order({"orderId": "X", "drop": {"lat": "nan", "lon": 1}}, START) is None
    assert parse_order({"orderId": "", "drop": {"lat": 12.9, "lon": 77.6}}, START) is None
    o = parse_order({"orderId": "X", "drop": {"lat": 12.9, "lon": 77.6}, "items": 999}, START)
    assert o["items"] == 20 and o["promise_ms"] == START + 60 * MIN_MS


def test_new_order_assigns_nearest_van_with_explain():
    h = Harness(vans=3)
    h.fleet("VAN-01", HUB_LAT, HUB_LON)
    h.fleet("VAN-02", KORA[0] - 0.002, KORA[1])          # ~200 m from the drop
    h.fleet("VAN-03", 12.95, 77.70)
    h.order("ORD-1", *KORA, promise_min=30, priority="express", area="Koramangala 5th Block")
    plans = h.drain()
    assert len(plans) == 1
    p = plans[0]
    assert p["vanId"] == "VAN-02" and p["reason"] == "new_order"
    assert [s["orderId"] for s in p["stops"]] == ["ORD-1"]
    s = p["stops"][0]
    for k in ("seq", "lat", "lon", "area", "eta", "promiseBy", "slackMin", "riskPct", "priority"):
        assert k in s
    d = p["decision"]
    assert d["action"] == "assign" and d["toVan"] == "VAN-02" and d["orderId"] == "ORD-1"
    assert "Assigned ORD-1 (Koramangala 5th Block, express) to VAN-02" in d["explain"]
    assert "Next best" in d["explain"]
    assert p["trace"][-1]["stage"] == "dispatcher" and p["trace"][0]["stage"] == "gen"
    assert isinstance(p["naiveStops"], list) and p["planVersion"] == 1
    # the naive shadow (its own virtual fleet, starting where the real vans were) got it too
    assert sum(len(v.queue) for v in h.app.naive.vans) == 1
    # duplicate order is ignored
    h.order("ORD-1", *KORA)
    assert h.drain() == []


def test_bad_messages_never_crash():
    h = Harness()
    for topic, msg in [
        ("orders.raw", {"type": "order"}),
        ("orders.raw", {"type": "order", "orderId": "Z", "drop": "nope"}),
        ("orders.raw", {"type": "delivered", "orderId": None}),
        ("orders.raw", {"type": "weird"}),
        ("traffic.raw", {"kind": "jam"}),
        ("traffic.raw", {"kind": "clear", "eventId": "unknown"}),
        ("fleet.state", {"vanId": 7, "lat": "x"}),
        ("fleet.state", {"vanId": "VAN-01", "lat": 999, "lon": 0}),
        ("other.topic", {"x": 1}),
    ]:
        h.app.on_message(topic, msg)
    h.app.on_tick(h.wall[0])
    assert h.app.orders == {}


def test_delivered_counts_on_time_and_late():
    h = Harness(vans=2)
    h.fleet("VAN-01", HUB_LAT, HUB_LON)
    h.fleet("VAN-02", HUB_LAT + 0.004, HUB_LON)
    h.order("A", *HSR_S3, promise_min=30)
    h.order("B", *KORA, promise_min=30)
    h.drain()
    van = next(v for v in h.app.vans.values() if "A" in v.stops)
    # A delivered on time (finished 10 sim-min from now)
    h.app.on_message("orders.raw", {"type": "delivered", "orderId": "A", "vanId": van.van_id,
                                    "simTs": iso_utc(h.sim() + 10 * MIN_MS)})
    plans = h.drain()
    assert plans and plans[-1]["reason"] == "delivered"
    assert "A" not in [s["orderId"] for s in plans[-1]["stops"]]
    # B completes 40 sim-min after now (> 30 min promise) -> late
    h.app.on_message("orders.raw", {"type": "delivered", "orderId": "B", "vanId": "VAN-01",
                                    "simTs": iso_utc(h.sim() + 40 * MIN_MS)})
    assert h.app.delivered == 2 and h.app.late == 1
    assert h.app.done == {"A": True, "B": False}
    # repeated delivered event is not double-counted
    h.app.on_message("orders.raw", {"type": "delivered", "orderId": "B", "vanId": "VAN-01",
                                    "simTs": iso_utc(h.sim())})
    assert h.app.delivered == 2


def test_breakdown_relocates_all_stops():
    h = Harness(vans=3)
    h.fleet("VAN-01", KORA[0], KORA[1] + 0.01)
    h.fleet("VAN-02", HUB_LAT, HUB_LON)
    h.fleet("VAN-03", 12.93, 77.66)
    for i in range(3):
        h.order(f"K{i}", KORA[0] + 0.002 * i, KORA[1], promise_min=25)
    h.drain()
    assert h.app.vans["VAN-01"].stops, "test setup: VAN-01 should own the Koramangala stops"
    owned = list(h.app.vans["VAN-01"].stops)
    # a long breakdown would make every stop late: all of them go to other vans
    h.app.on_message("traffic.raw", {"kind": "breakdown", "eventId": "BRK-1", "zoneId": "VAN",
                                     "vanId": "VAN-01", "durationMin": 30,
                                     "simTs": iso_utc(h.sim())})
    plans = h.drain()
    assert h.app.vans["VAN-01"].stops == []
    broken = [p for p in plans if p["vanId"] == "VAN-01"]
    assert broken and broken[-1]["stops"] == [] and broken[-1]["reason"] == "breakdown"
    assert broken[-1]["available"] is False
    moves = [p["decision"] for p in plans if p["decision"]]
    assert sorted(d["orderId"] for d in moves) == sorted(owned)
    assert all(d["fromVan"] == "VAN-01" and d["toVan"] != "VAN-01" for d in moves)
    assert all("VAN-01 broke down" in d["explain"] for d in moves)
    # deltaMin is the real change in arrival time: sooner than waiting 30 min
    assert all(d["deltaMin"] is not None and d["deltaMin"] < 0 for d in moves)
    assert all("costDeltaMin" in d for d in moves)
    # a new order is not given to the broken van
    h.order("K9", *KORA)
    assert "K9" not in h.app.vans["VAN-01"].stops


def test_short_breakdown_keeps_stops_when_waiting_is_better():
    h = Harness(vans=3)
    h.fleet("VAN-01", KORA[0], KORA[1] + 0.01)
    h.fleet("VAN-02", HUB_LAT, HUB_LON)
    h.fleet("VAN-03", 12.93, 77.66)
    for i in range(3):
        h.order(f"K{i}", KORA[0] + 0.002 * i, KORA[1], promise_min=90)
    h.drain()
    owned = list(h.app.vans["VAN-01"].stops)
    assert owned
    h.app.on_message("traffic.raw", {"kind": "breakdown", "eventId": "BRK-2", "zoneId": "VAN",
                                     "vanId": "VAN-01", "durationMin": 5,
                                     "simTs": iso_utc(h.sim())})
    plans = h.drain()
    # 90-min promises survive a 5-min stop; a cross-town detour would not help anyone
    assert h.app.vans["VAN-01"].stops == owned
    assert not [p for p in plans if p["decision"]]
    assert any(p["vanId"] == "VAN-01" and p["available"] is False for p in plans)


def test_jam_triggers_move_with_traffic_explain():
    h = Harness(vans=2)
    app = h.app
    h.fleet("VAN-01", 12.9170, 77.6050)    # west of Silk Board
    h.fleet("VAN-02", HUB_LAT, HUB_LON)    # east, ~1.2 km from the drop
    now = h.sim()
    # hand-place the order on VAN-01 (as if assigned before the jam)
    app.orders["J1"] = {"orderId": "J1", "lat": HSR_S3[0], "lon": HSR_S3[1],
                        "promise_ms": now + 18 * MIN_MS, "serviceMin": 3, "items": 2,
                        "priority": "express", "area": "HSR Layout Sector 3"}
    app.vans["VAN-01"].stops = ["J1"]
    app.on_message("traffic.raw", {"kind": "jam", "eventId": "TRF-1", "zoneId": "SILK_BOARD",
                                   "label": "Silk Board junction", "speedFactor": 0.3,
                                   "durationMin": 15, "simTs": iso_utc(now)})
    h.advance(1000)
    app.on_tick(h.wall[0])
    # phase 1: every van re-emitted with traffic-aware ETAs, nothing moved yet
    plans = h.drain()
    assert {p["vanId"] for p in plans} == {"VAN-01", "VAN-02"}
    assert all(p["reason"] == "traffic" and p["decision"] is None for p in plans)
    j1 = next(p for p in plans if p["vanId"] == "VAN-01")["stops"][0]
    assert j1["orderId"] == "J1" and j1["riskPct"] >= 50
    # phase 2 (after the search delay): the move
    h.advance(1600)
    app.on_tick(h.wall[0])
    plans = h.drain()
    assert {p["vanId"] for p in plans} == {"VAN-01", "VAN-02"}
    assert all(p["reason"] == "reassign" for p in plans)
    assert app.vans["VAN-02"].stops == ["J1"] and app.vans["VAN-01"].stops == []
    d = next(p["decision"] for p in plans if p["vanId"] == "VAN-02")
    assert d["action"] == "move" and d["fromVan"] == "VAN-01" and d["toVan"] == "VAN-02"
    assert d["riskBefore"] > d["riskAfter"] and d["deltaMin"] < 0
    assert "Silk Board jam (×0.3)" in d["explain"]
    # cooldown: the order cannot be moved again for 5 sim-min
    assert not app._can_move("J1", "VAN-02")


def _jam_setup(orders):
    """VAN-01 west of Silk Board owns `orders` (oid -> (lat, lon, promise_min));
    VAN-02 waits at the hub east of the junction. Returns the harness after the
    jam's phase-1 re-emit has been drained (phase-1 plans returned too)."""
    h = Harness(vans=2)
    app = h.app
    h.fleet("VAN-01", 12.9170, 77.6050)
    h.fleet("VAN-02", HUB_LAT, HUB_LON)
    now = h.sim()
    for oid, (lat, lon, pmin) in orders.items():
        app.orders[oid] = {"orderId": oid, "lat": lat, "lon": lon,
                           "promise_ms": now + pmin * MIN_MS, "serviceMin": 3, "items": 2,
                           "priority": "express", "area": "HSR"}
    app.vans["VAN-01"].stops = list(orders)
    app.on_message("traffic.raw", {"kind": "jam", "eventId": "TRF-1", "zoneId": "SILK_BOARD",
                                   "label": "Silk Board junction", "speedFactor": 0.3,
                                   "durationMin": 15, "simTs": iso_utc(now)})
    h.advance(1000)
    app.on_tick(h.wall[0])
    return h, h.drain()


def test_move_delta_is_real_eta_minutes_not_cost():
    h, phase1 = _jam_setup({"J1": (HSR_S3[0], HSR_S3[1], 18)})
    eta_before = next(s for p in phase1 if p["vanId"] == "VAN-01"
                      for s in p["stops"] if s["orderId"] == "J1")["eta"]
    h.advance(1600)
    h.app.on_tick(h.wall[0])
    plans = h.drain()
    p2 = next(p for p in plans if p["vanId"] == "VAN-02")
    d = p2["decision"]
    eta_after = next(s for s in p2["stops"] if s["orderId"] == "J1")["eta"]
    from lib.sim import parse_iso_ms
    real = (parse_iso_ms(eta_after) - parse_iso_ms(eta_before)) / MIN_MS
    assert d["deltaMin"] < 0
    assert abs(d["deltaMin"] - real) < 0.3          # arrival change, in minutes
    assert d["costDeltaMin"] < 0 and d["costDeltaMin"] != d["deltaMin"]  # cost kept separately
    assert f"arrives {abs(d['deltaMin']):g} min sooner" in d["explain"]
    assert "cost-min" not in d["explain"]


def test_two_moves_to_one_van_emit_two_decisions():
    h, _ = _jam_setup({"J1": (HSR_S3[0], HSR_S3[1], 18),
                       "J2": (HSR_S3[0] - 0.003, HSR_S3[1] + 0.002, 20)})
    h.advance(1600)
    h.app.on_tick(h.wall[0])
    plans = h.drain()
    assert sorted(h.app.vans["VAN-02"].stops) == ["J1", "J2"]
    to_van2 = [p["decision"] for p in plans if p["vanId"] == "VAN-02" and p["decision"]]
    moved = sorted(d["orderId"] for d in to_van2 if d["action"] == "move")
    assert moved == ["J1", "J2"]                     # one plan message per decision
    versions = [p["planVersion"] for p in plans if p["vanId"] == "VAN-02"]
    assert versions == sorted(versions) and len(set(versions)) == len(versions)
    # the source van announces both moves too (the bridge dedups by decision content)
    from_van1 = sorted(p["decision"]["orderId"] for p in plans
                       if p["vanId"] == "VAN-01" and p["decision"])
    assert from_van1 == ["J1", "J2"]


def test_route_causes_and_phrase():
    tr = TrafficState()
    tr.apply({"kind": "jam", "eventId": "T", "zoneId": "SILK_BOARD", "speedFactor": 0.3,
              "simTs": iso_utc(START), "durationMin": 10})
    tr.apply({"kind": "rain", "eventId": "R", "speedFactor": 0.7,
              "simTs": iso_utc(START), "durationMin": 10})
    evs = route_causes(12.917, 77.605, [{"lat": HSR_S3[0], "lon": HSR_S3[1]}], 0, START + 1, tr)
    assert [event_phrase(e) for e in evs] == ["Silk Board jam (×0.3)", "city-wide rain (×0.7)"]


def test_periodic_reemit_and_kpi():
    h = Harness(vans=3)
    h.app.on_tick(h.wall[0])             # first tick: anchors timers, emits first KPI
    kpis = h.drain("kpi.compare")
    assert len(kpis) == 1
    k = kpis[0]
    for key in ("dabba", "naive", "breachesAvoided", "avoidedOrders", "eventsPerSec",
                "p50LatencyMs", "caption", "hubId", "simTs", "trace"):
        assert key in k
    assert k["dabba"]["onTimePct"] == 100.0 and "seed 42" in k["caption"]
    h.drain()
    h.advance(8000)                      # 32 sim-s later
    h.app.on_tick(h.wall[0])
    plans = h.drain()
    assert sorted(p["vanId"] for p in plans) == ["VAN-01", "VAN-02", "VAN-03"]
    assert all(p["reason"] == "periodic" and p["decision"] is None for p in plans)


def test_breaches_avoided_and_latency():
    h = Harness(vans=2)
    h.fleet("VAN-01", HUB_LAT, HUB_LON)   # latency sample: 300 ms
    h.app.done["X"] = True
    h.app.naive.outcome["X"] = False
    h.app.done["Y"] = True
    h.app.naive.outcome["Y"] = True
    k = h.app.build_kpi(h.sim())
    assert k["breachesAvoided"] == 1 and k["avoidedOrders"] == ["X"]
    assert k["p50LatencyMs"] == 300


def test_naive_fleet_delivers_fifo_and_scores():
    nf = NaiveFleet(["VAN-01"])
    tr = TrafficState()
    nf.step(START, tr)
    near = {"orderId": "N1", "lat": HUB_LAT + 0.01, "lon": HUB_LON, "promise_ms": START + 60 * MIN_MS,
            "serviceMin": 3, "items": 1}
    tight = {"orderId": "N2", "lat": KORA[0], "lon": KORA[1], "promise_ms": START + 1 * MIN_MS,
             "serviceMin": 3, "items": 1}
    nf.assign(near, tr, START)
    nf.assign(tight, tr, START)
    assert nf.predicted_late(START, tr) == {"N2"}
    for minute in range(1, 61):  # the app steps every tick; big jumps are capped
        nf.step(START + minute * MIN_MS, tr)
    assert nf.delivered == 2 and nf.late == 1
    assert nf.outcome == {"N1": True, "N2": False}
    assert nf.km > 0 and nf.active_orders() == 0


def test_resync_rebuilds_open_orders():
    h = Harness(vans=2)
    now = h.sim()
    for oid in ("R1", "R2", "R3"):
        h.bus.publish("orders.raw", oid, {
            "type": "order", "orderId": oid, "simTs": iso_utc(now),
            "drop": {"lat": KORA[0], "lon": KORA[1], "area": "Koramangala"},
            "promiseBy": iso_utc(now + 60 * MIN_MS), "items": 1})
    h.bus.publish("orders.raw", "R2", {"type": "delivered", "orderId": "R2", "simTs": iso_utc(now)})
    h.bus.publish("dispatch.plan", "VAN-02", {"vanId": "VAN-02", "stops": [{"orderId": "R1"}]})
    h.app.resync = True
    h.app.on_start(h.wall[0])
    assert set(h.app.orders) == {"R1", "R3"}
    assert "R1" in h.app.vans["VAN-02"].stops
    assert {o for v in h.app.vans.values() for o in v.stops} == {"R1", "R3"}


def test_build_contract():
    cfg = load_config({"ROLE": "dispatcher", "BUS": "memory"})
    app, ins, outs, tick = build(cfg)
    assert ins == ["orders.raw", "traffic.raw", "fleet.state"]
    assert outs == ["dispatch.plan", "kpi.compare"]
    assert hasattr(app, "on_message") and hasattr(app, "on_tick") and tick <= 1000


def test_orders_held_until_fleet_reports():
    """Warm-start orders that arrive before any fleet.state are planned from real positions."""
    h = Harness(vans=2)
    h.order("W1", *KORA, promise_min=40)
    assert h.drain() == [] and h.app.held
    h.fleet("VAN-01", HUB_LAT, HUB_LON)
    h.fleet("VAN-02", KORA[0] - 0.002, KORA[1])
    h.app.on_tick(h.wall[0])
    plans = h.drain()
    assert [p["vanId"] for p in plans] == ["VAN-02"]
    # naive shadow vans start where the real vans first reported
    assert abs(h.app.naive.by_id["VAN-02"].lat - (KORA[0] - 0.002)) < 1e-9
    assert h.app.naive.by_id["VAN-02"].queue[0]["orderId"] == "W1"


def test_orders_released_after_hold_timeout():
    h = Harness(vans=2)
    h.fleet("VAN-01", HUB_LAT, HUB_LON)  # VAN-02 never reports
    h.order("W1", *KORA, promise_min=40)
    assert h.drain() == []
    h.advance(3_500)
    h.app.on_tick(h.wall[0])
    assert any(p["reason"] == "new_order" for p in h.drain())
