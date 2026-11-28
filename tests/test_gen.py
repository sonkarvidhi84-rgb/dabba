"""Tests for apps/gen.py: warm start, closed-loop plan following, traffic, scenario."""
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from apps import gen as genmod  # noqa: E402
from apps.gen import GenApp, build  # noqa: E402
from lib.bus import MemoryBus  # noqa: E402
from lib.config import load_config  # noqa: E402
from lib.geo import haversine_km  # noqa: E402
from lib.sim import MIN_MS, SimClock, default_sim_start_ms, iso_utc, parse_iso_ms  # noqa: E402
from lib.travel import leg_minutes  # noqa: E402
from lib.zones import HUB_LAT, HUB_LON, drop_area  # noqa: E402

SIM0 = default_sim_start_ms(18.0, 1_795_000_000_000)
WALL0 = 1_795_000_000_000


class Rig:
    """GenApp on a MemoryBus with a fake wall clock we can step."""

    def __init__(self, **env):
        base = {"BUS": "memory", "ROLE": "gen", "SIM_SPEED": "4", "SEED": "42"}
        base.update({k: str(v) for k, v in env.items()})
        self.cfg = load_config(base)
        self.wall = [WALL0]
        self.clock = SimClock(self.cfg.sim_speed, start_sim_ms=SIM0, wall_fn=lambda: self.wall[0])
        self.bus = MemoryBus("t")
        self.app = GenApp(self.cfg, clock=self.clock)
        self.app.attach(self.bus)
        self.app.on_start(self.wall[0])

    def sim(self):
        return self.clock.now_ms()

    def run_sim_minutes(self, minutes, wall_step_ms=1000):
        end = self.sim() + minutes * MIN_MS
        while self.sim() < end:
            self.wall[0] += wall_step_ms
            self.app.on_tick(self.wall[0])

    def hist(self, topic):
        return self.bus.history(topic)

    def plan(self, vid, stops, version=1):
        self.app.on_message("dispatch.plan", {
            "v": 1, "vanId": vid, "planVersion": version, "ts": iso_utc(self.wall[0]),
            "stops": [dict(s, seq=i + 1) for i, s in enumerate(stops)]})

    def put(self, vid, lat, lon):
        v = self.app.vans[vid]
        v.lat, v.lon = lat, lon


def area_stop(oid, area_id):
    a = drop_area(area_id)
    return {"orderId": oid, "lat": a["lat"], "lon": a["lon"], "area": a["name"]}


def test_warm_start_shapes():
    r = Rig()
    orders = r.hist("orders.raw")
    assert len(orders) == genmod.WARM_ORDERS
    for o in orders:
        assert o["type"] == "order" and o["v"] == 1 and o["hubId"] == "HSR-1"
        assert {"lat", "lon", "area"} <= o["drop"].keys()
        assert o["priority"] in ("express", "standard")
        assert parse_iso_ms(o["promiseBy"]) > parse_iso_ms(o["simTs"])
        assert o["trace"][0]["stage"] == "gen"
    gps = r.hist("gps.raw")
    assert len(gps) == 8 and {g["vanId"] for g in gps} == {f"VAN-0{i}" for i in range(1, 9)}
    for g in gps:
        assert g["status"] in ("driving", "at_stop", "idle", "breakdown")
        assert {"lat", "lon", "speedKmh", "headingDeg", "seq", "loadItems", "simTs", "ts"} <= g.keys()


def test_gps_once_per_wall_second_and_vans_return_to_hub():
    r = Rig(ORDER_RATE_PER_MIN=0)
    n0 = len(r.hist("gps.raw"))
    for _ in range(5):
        r.wall[0] += 1000
        r.app.on_tick(r.wall[0])
    assert len(r.hist("gps.raw")) - n0 == 5 * 8
    seqs = [g["seq"] for g in r.hist("gps.raw") if g["vanId"] == "VAN-01"]
    assert seqs == sorted(seqs) and len(set(seqs)) == len(seqs)
    # with no plans, vans drive back to the hub and park
    r.run_sim_minutes(40, wall_step_ms=5000)
    for v in r.app.vans.values():
        assert v.status == "idle" and haversine_km(v.lat, v.lon, HUB_LAT, HUB_LON) < 0.01


def test_follows_plan_dwells_and_delivers():
    r = Rig(ORDER_RATE_PER_MIN=0)
    oid = r.hist("orders.raw")[0]["orderId"]
    o = r.hist("orders.raw")[0]
    r.put("VAN-01", HUB_LAT, HUB_LON)
    r.plan("VAN-01", [{"orderId": oid, "lat": o["drop"]["lat"], "lon": o["drop"]["lon"]}])
    r.wall[0] += 1000
    r.app.on_tick(r.wall[0])
    assert r.app.vans["VAN-01"].status == "driving"
    assert r.hist("gps.raw")[-8]["nextOrderId"] == oid
    expected = leg_minutes(HUB_LAT, HUB_LON, o["drop"]["lat"], o["drop"]["lon"], r.sim())
    r.run_sim_minutes(expected * 1.15 + o["serviceMin"] + 1)
    done = [m for m in r.hist("orders.raw") if m.get("type") == "delivered"]
    assert [d["orderId"] for d in done] == [oid]
    d = done[0]
    assert d["vanId"] == "VAN-01" and isinstance(d["onTime"], bool) and d["lateMin"] >= 0
    # travel + dwell matches the shared travel model within the +/-10 % noise
    took = (parse_iso_ms(d["simTs"]) - SIM0) / MIN_MS - o["serviceMin"]
    assert expected * 0.85 <= took <= expected * 1.15 + 0.5
    # delivered orders are never re-added by a stale/late plan
    r.plan("VAN-02", [{"orderId": oid, "lat": 12.93, "lon": 77.62}], version=5)
    assert r.app.vans["VAN-02"].stops == []


def test_plan_change_mid_leg_heads_to_new_first_stop():
    r = Rig(ORDER_RATE_PER_MIN=0)
    r.put("VAN-01", HUB_LAT, HUB_LON)
    a, b = area_stop("ORD-A", "KOR_5"), area_stop("ORD-B", "BELLANDUR")
    r.plan("VAN-01", [a], version=1)
    r.run_sim_minutes(2)
    van = r.app.vans["VAN-01"]
    d_b = haversine_km(van.lat, van.lon, b["lat"], b["lon"])
    r.plan("VAN-01", [b, a], version=2)
    r.run_sim_minutes(2)
    assert haversine_km(van.lat, van.lon, b["lat"], b["lon"]) < d_b - 0.2
    assert van.next_order_id == "ORD-B"
    # stale plan (older version, older ts) is ignored
    r.app.on_message("dispatch.plan", {"vanId": "VAN-01", "planVersion": 1, "ts": iso_utc(WALL0 - 5000),
                                       "stops": [a]})
    assert van.next_order_id == "ORD-B" and r.app.stats["stale_plans"] == 1
    # moving an order to another van removes it from the first one
    r.plan("VAN-02", [a], version=1)
    assert [s["orderId"] for s in van.stops] == ["ORD-B"]


def test_breakdown_freezes_van_and_jam_slows_it():
    r = Rig(ORDER_RATE_PER_MIN=0)
    r.put("VAN-01", HUB_LAT, HUB_LON)
    r.plan("VAN-01", [area_stop("ORD-A", "KOR_5")])
    r.run_sim_minutes(1)
    van = r.app.vans["VAN-01"]
    r.app.on_message("traffic.raw", {"type": "traffic", "eventId": "INJ-1", "kind": "breakdown",
                                     "vanId": "VAN-01", "durationMin": 5, "simTs": iso_utc(r.sim()),
                                     "source": "dashboard"})
    pos = (van.lat, van.lon)
    r.run_sim_minutes(3)
    assert (van.lat, van.lon) == pos and van.status == "breakdown"
    assert r.hist("gps.raw")[-8]["status"] == "breakdown"
    r.run_sim_minutes(3)
    assert van.status == "driving" and (van.lat, van.lon) != pos
    # clear for the expired breakdown is announced on traffic.raw
    assert any(m["kind"] == "clear" and m["eventId"] == "INJ-1" for m in r.hist("traffic.raw"))

    # jam: same leg through Silk Board takes longer than free flow
    def moved(with_jam):
        rr = Rig(ORDER_RATE_PER_MIN=0)
        rr.put("VAN-01", 12.9160, 77.6300)
        rr.plan("VAN-01", [area_stop("ORD-X", "BTM_1")])
        if with_jam:
            rr.app.on_message("traffic.raw", {"type": "traffic", "eventId": "J", "kind": "jam",
                                              "zoneId": "SILK_BOARD", "speedFactor": 0.3,
                                              "durationMin": 30, "simTs": iso_utc(rr.sim())})
        v = rr.app.vans["VAN-01"]
        rr.run_sim_minutes(2)
        return haversine_km(12.9160, 77.6300, v.lat, v.lon)
    assert moved(True) < moved(False) * 0.5


def test_injected_event_with_lagging_clock_is_rebased():
    r = Rig(ORDER_RATE_PER_MIN=0)
    old = iso_utc(r.sim() - 60 * MIN_MS)
    r.app.on_message("traffic.raw", {"type": "traffic", "eventId": "INJ-9", "kind": "jam",
                                     "zoneId": "AGARA", "speedFactor": 0.4, "durationMin": 10,
                                     "simTs": old, "source": "dashboard"})
    ev = r.app.traffic.events["INJ-9"]
    assert ev.active(r.sim()) and ev.until_ms == r.sim() + 10 * MIN_MS


def test_demo_scenario_timeline_and_loop():
    r = Rig(ORDER_RATE_PER_MIN=0, SCENARIO_LOOP_MIN=12)
    r.run_sim_minutes(19, wall_step_ms=3000)
    traffic = [m for m in r.hist("traffic.raw") if m["kind"] != "clear"]
    kinds = [(m["kind"], m["zoneId"] if m["kind"] != "breakdown" else m["vanId"]) for m in traffic]
    assert kinds == [("jam", "SILK_BOARD"), ("breakdown", "VAN-04"), ("rain", "CITY")]
    jam = traffic[0]
    assert jam["speedFactor"] == 0.3 and jam["durationMin"] == 15 and len(jam["polygon"]) >= 3
    assert jam["source"] == "scenario" and parse_iso_ms(jam["until"]) > parse_iso_ms(jam["simTs"])
    assert abs((parse_iso_ms(jam["simTs"]) - SIM0) / MIN_MS - 6) < 0.2
    express = [o for o in r.hist("orders.raw") if o.get("type") == "order" and not o.get("warm")]
    assert [o["drop"]["areaId"] for o in express] == ["KOR_5", "BTM_1", "MADIWALA"]
    assert all(o["priority"] == "express" for o in express)
    # T+3 tight promise; the T+4.5 pair (behind Silk Board) are placed before the T+6 jam
    assert abs((parse_iso_ms(express[1]["simTs"]) - SIM0) / MIN_MS - 4.5) < 0.2
    # the jam (15 min from T+6) has ended by T+22 and a clear was published
    r.run_sim_minutes(4, wall_step_ms=3000)
    assert any(m["kind"] == "clear" and m["eventId"] == jam["eventId"] for m in r.hist("traffic.raw"))
    # next loop (48 sim-min) replays the script
    r.run_sim_minutes(48 - 23 + 7, wall_step_ms=5000)
    assert r.app.loop_idx == 1
    assert sum(1 for m in r.hist("traffic.raw") if m["kind"] == "jam") == 2


def test_poisson_orders_and_random_scenario():
    r = Rig(ORDER_RATE_PER_MIN=1.5, SCENARIO="random")
    r.run_sim_minutes(60, wall_step_ms=5000)
    new = [o for o in r.hist("orders.raw") if o.get("type") == "order" and not o.get("warm")]
    assert 25 <= len(new) <= 110
    ids = [o["orderId"] for o in r.hist("orders.raw") if o.get("type") == "order"]
    assert len(ids) == len(set(ids))
    for o in new:
        window = (parse_iso_ms(o["promiseBy"]) - parse_iso_ms(o["simTs"])) / MIN_MS
        assert (29 <= window <= 31) if o["priority"] == "express" else (59 <= window <= 121)
    assert any(m["kind"] in ("jam", "rain", "breakdown") for m in r.hist("traffic.raw"))


def test_bad_input_never_crashes():
    r = Rig(ORDER_RATE_PER_MIN=0)
    for topic, msg in [
        ("dispatch.plan", {"vanId": "VAN-01", "stops": "nope"}),
        ("dispatch.plan", {"vanId": "VAN-99", "stops": []}),
        ("dispatch.plan", {"vanId": "VAN-01", "planVersion": "x",
                           "stops": [None, {"orderId": 5}, {"orderId": "O", "lat": "nan", "lon": 1},
                                     {"orderId": "OK", "lat": 12.92, "lon": 77.63}]}),
        ("traffic.raw", {"kind": "jam", "eventId": "J1", "zoneId": "NOWHERE"}),
        ("traffic.raw", {"kind": "teleport"}),
        ("traffic.raw", {"kind": "clear", "eventId": "missing"}),
        ("other", {"hello": 1}),
    ]:
        r.app.on_message(topic, msg)
    r.app.on_message("gps.raw", None)  # type: ignore[arg-type]
    assert [s["orderId"] for s in r.app.vans["VAN-01"].stops] == ["OK"]
    r.run_sim_minutes(1)


def test_build_defaults_and_overrides():
    cfg = load_config({"ROLE": "gen", "BUS": "memory", "TICK_MS": "5000"})
    app, ins, outs, tick = build(cfg)
    assert ins == ["traffic.raw", "dispatch.plan"]
    assert outs == ["gps.raw", "orders.raw", "traffic.raw"] and tick == 1000
    cfg = load_config({"ROLE": "gen", "OUT_TOPICS": "a,b,c", "VAN_COUNT": "3"})
    app, ins, outs, tick = build(cfg)
    assert (app.t_gps, app.t_orders, app.t_traffic) == ("a", "b", "c") and len(app.vans) == 3
