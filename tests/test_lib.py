"""Tests for lib/: travel, eta, insertion, localsearch, MemoryBus, config, run_app."""
from __future__ import annotations

import os
import sys
import threading

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from lib.bus import MemoryBus, run_app  # noqa: E402
from lib.config import load_config  # noqa: E402
from lib.eta import eta_walk, normal_cdf  # noqa: E402
from lib.geo import haversine_km, point_in_polygon  # noqa: E402
from lib.insertion import VanPlan, cheapest_insertion, route_cost  # noqa: E402
from lib.localsearch import improve  # noqa: E402
from lib.sim import MIN_MS, default_sim_start_ms, iso_utc, make_rng, parse_iso_ms  # noqa: E402
from lib.trace import add_hop, latency_ms  # noqa: E402
from lib.travel import TrafficState, leg_minutes  # noqa: E402
from lib.zones import DROP_AREAS, HOTSPOTS, HUB_LAT, HUB_LON, random_drop, zone_of  # noqa: E402

NOW = default_sim_start_ms(18.0, 1_795_000_000_000)  # fixed evening sim time


def jam(factor=0.3, zone="SILK_BOARD", eid="TRF-1", minutes=30):
    return {"kind": "jam", "eventId": eid, "zoneId": zone, "speedFactor": factor,
            "simTs": iso_utc(NOW), "durationMin": minutes}


def stop(oid, area, promise_min, items=2, priority="standard"):
    a = next(x for x in DROP_AREAS if x["id"] == area)
    return {"orderId": oid, "lat": a["lat"], "lon": a["lon"], "items": items,
            "priority": priority, "serviceMin": 3, "promise_ms": NOW + promise_min * MIN_MS}


# ---- geo / zones ----------------------------------------------------------
def test_geo_basics():
    assert abs(haversine_km(12.9, 77.6, 12.91, 77.6) - 1.112) < 0.01
    poly = HOTSPOTS["SILK_BOARD"]["polygon"]
    assert point_in_polygon(12.9177, 77.6238, poly)
    assert not point_in_polygon(HUB_LAT, HUB_LON, poly)
    assert not point_in_polygon(1, 2, "garbage")
    assert zone_of(12.9177, 77.6238) == "SILK_BOARD"
    assert zone_of(HUB_LAT, HUB_LON) == "HUB"
    d = random_drop(make_rng(42, "t"))
    assert {"lat", "lon", "area", "areaId"} <= d.keys()
    assert len(DROP_AREAS) >= 25 and len(HOTSPOTS) == 6


# ---- travel ---------------------------------------------------------------
def test_travel_monotonic_in_distance_and_traffic():
    a = (HUB_LAT, HUB_LON)
    near = leg_minutes(*a, 12.9150, 77.6400, NOW)
    far = leg_minutes(*a, 12.9352, 77.6245, NOW)
    assert 0 < near < far
    assert leg_minutes(*a, *a, NOW) == 0.0

    btm = (12.9166, 77.6101)  # hub -> BTM crosses the Silk Board polygon
    free = leg_minutes(*a, *btm, NOW)
    prev = free
    for f in (0.8, 0.5, 0.3, 0.1):
        ts = TrafficState()
        ts.apply(jam(f), NOW)
        t = leg_minutes(*a, *btm, NOW, ts)
        assert t > prev - 1e-9
        prev = t
    # rain slows every leg by exactly 1/0.7
    rain = TrafficState()
    rain.apply({"kind": "rain", "eventId": "R", "zoneId": "CITY", "speedFactor": 0.7,
                "simTs": iso_utc(NOW), "durationMin": 10}, NOW)
    assert abs(leg_minutes(*a, *btm, NOW, rain) - free / 0.7) < 1e-6


def test_traffic_expiry_clear_and_bad_input():
    ts = TrafficState()
    ts.apply(jam(minutes=10), NOW)
    assert ts.factor_at(12.9177, 77.6238, NOW) == 0.3
    assert ts.factor_at(12.9177, 77.6238, NOW + 11 * MIN_MS) == 1.0
    ts.apply({"kind": "clear", "eventId": "TRF-1"})
    assert not ts.events
    assert ts.apply({"kind": "jam"}) is None
    assert ts.apply("nope") is None
    ts.apply({"kind": "breakdown", "eventId": "B", "vanId": "VAN-04",
              "simTs": iso_utc(NOW), "durationMin": 10}, NOW)
    assert ts.breakdown_until("VAN-04", NOW) == NOW + 10 * MIN_MS
    assert ts.factor_at(HUB_LAT, HUB_LON, NOW) == 1.0  # breakdown is not an area event


def test_night_is_faster():
    a, b = (HUB_LAT, HUB_LON), (12.9352, 77.6245)
    night = default_sim_start_ms(23.0, 1_795_000_000_000)
    assert leg_minutes(*a, *b, night) < leg_minutes(*a, *b, NOW)


# ---- eta / risk -----------------------------------------------------------
def test_normal_cdf():
    assert abs(normal_cdf(0) - 0.5) < 1e-12
    assert normal_cdf(3) > 0.99 and normal_cdf(-3) < 0.01


def test_eta_risk_sanity():
    loose = [stop("A", "KOR_5", 120)]
    tight = [stop("A", "KOR_5", 5)]
    e_loose = eta_walk(HUB_LAT, HUB_LON, loose, NOW)[0]
    e_tight = eta_walk(HUB_LAT, HUB_LON, tight, NOW)[0]
    assert e_loose.eta_ms == e_tight.eta_ms > NOW
    assert e_loose.risk < 0.05 and e_loose.slack_min > 0
    assert e_tight.risk > 0.95 and e_tight.late_min > 0
    # later stops have later ETAs and wider sigma
    route = [stop("A", "HSR_S1", 60), stop("B", "AGARA", 60), stop("C", "BELLANDUR", 60)]
    etas = eta_walk(HUB_LAT, HUB_LON, route, NOW)
    assert [e.seq for e in etas] == [1, 2, 3]
    assert etas[0].eta_ms < etas[1].eta_ms < etas[2].eta_ms
    assert etas[0].sigma_min < etas[1].sigma_min < etas[2].sigma_min
    # a jam on the path raises risk; promiseBy ISO works too
    s = stop("X", "BTM_1", 25)
    s.pop("promise_ms")
    s["promiseBy"] = iso_utc(NOW + 25 * MIN_MS)
    ts = TrafficState()
    ts.apply(jam(0.3), NOW)
    assert eta_walk(HUB_LAT, HUB_LON, [s], NOW, ts)[0].risk > \
        eta_walk(HUB_LAT, HUB_LON, [s], NOW)[0].risk
    # malformed stop does not crash
    assert len(eta_walk(HUB_LAT, HUB_LON, [{"orderId": "bad"}], NOW)) == 1


# ---- insertion ------------------------------------------------------------
def fleet():
    return [VanPlan("VAN-01", HUB_LAT, HUB_LON, [stop("A", "KOR_5", 60)]),
            VanPlan("VAN-02", 12.9200, 77.6640, [stop("B", "BELLANDUR", 60)]),
            VanPlan("VAN-03", HUB_LAT, HUB_LON, [], available=False)]


def test_insertion_picks_nearby_van_and_respects_availability():
    order = stop("N", "SARJAPUR_RD", 45)
    ins = cheapest_insertion(order, fleet(), NOW)
    assert ins is not None and ins.van_id == "VAN-02"  # VAN-03 broken down
    assert any(s["orderId"] == "N" for s in ins.new_stops)
    assert ins.cost.total >= ins.base_cost.total - 1e-9


def test_insertion_capacity():
    vans = fleet()
    vans[0].stops[0]["items"] = 18
    vans[1].stops[0]["items"] = 19
    assert cheapest_insertion(stop("N", "KOR_4", 60, items=3), vans, NOW) is None
    ins = cheapest_insertion(stop("N", "KOR_4", 60, items=2), vans, NOW)
    assert ins.van_id == "VAN-01"  # only van with room for 2
    assert sum(s["items"] for s in ins.new_stops) <= 20


def test_insertion_respects_locked_prefix():
    van = VanPlan("V", HUB_LAT, HUB_LON, [stop("A", "DOMLUR", 60), stop("B", "EJIPURA", 60)],
                  locked=1)
    ins = cheapest_insertion(stop("N", "HSR_S4", 20, priority="express"), [van], NOW)
    assert ins.position >= 1 and ins.new_stops[0]["orderId"] == "A"


# ---- local search ---------------------------------------------------------
def test_localsearch_never_worsens_and_fixes_bad_order():
    # deliberately bad sequence: far stop first, tight near stop last
    van = VanPlan("VAN-01", HUB_LAT, HUB_LON,
                  [stop("FAR", "DOMLUR", 120), stop("MID", "EJIPURA", 120),
                   stop("NEAR", "HSR_S4", 15, priority="express")])
    other = VanPlan("VAN-02", 12.9150, 77.6400, [])
    res = improve([van, other], NOW, budget_ms=2000)
    assert res.cost_after <= res.cost_before + 1e-9
    assert res.cost_after < res.cost_before - 1.5
    assert res.moves
    assert {s["orderId"] for v in res.vans for s in v.stops} == {"FAR", "MID", "NEAR"}
    assert [s["orderId"] for s in van.stops] == ["FAR", "MID", "NEAR"]  # input untouched


def test_localsearch_random_fleets_never_worse():
    rng = make_rng(7, "ls")
    for trial in range(6):
        vans = []
        for i in range(4):
            stops = []
            for j in range(rng.randint(0, 4)):
                a = rng.choice(DROP_AREAS)
                stops.append({"orderId": f"O{trial}{i}{j}", "lat": a["lat"], "lon": a["lon"],
                              "items": rng.randint(1, 4), "serviceMin": 3,
                              "promise_ms": NOW + rng.randint(10, 90) * MIN_MS,
                              "priority": rng.choice(["express", "standard"])})
            vans.append(VanPlan(f"V{i}", HUB_LAT, HUB_LON, stops))
        res = improve(vans, NOW, budget_ms=300)
        assert res.cost_after <= res.cost_before + 1e-9
        assert sum(len(v.stops) for v in res.vans) == sum(len(v.stops) for v in vans)
        for v in res.vans:
            assert route_cost(v, None, NOW).total >= 0


def test_localsearch_can_move_hook_blocks_relocation():
    van = VanPlan("VAN-01", 12.9600, 77.6380, [stop("T", "SARJAPUR_RD", 10)])
    other = VanPlan("VAN-02", 12.9130, 77.6700, [])
    res = improve([van, other], NOW, can_move=lambda oid, frm: False, budget_ms=500)
    assert not any(m["action"] == "move" for m in res.moves)


# ---- bus ------------------------------------------------------------------
def test_memory_bus_fanout_to_two_groups():
    bus = MemoryBus("vidhi")
    bus.publish("gps.raw", "early", {"n": 0})
    s1 = bus.subscribe(["gps.raw"], "vidhi.g1")
    s2 = bus.subscribe(["gps.raw", "orders.raw"], "vidhi.g2")
    for i in range(1, 4):
        bus.publish("gps.raw", "VAN-01", {"n": i})
    bus.publish("orders.raw", "ORD-1", {"o": 1})
    m1 = s1.poll(100)
    m2 = s2.poll(100)
    assert [m["n"] for _, m in m1] == [1, 2, 3]
    assert [t for t, _ in m2] == ["gps.raw"] * 3 + ["orders.raw"]
    m1[0][1]["n"] = 99  # consumers get independent copies
    assert m2[0][1]["n"] == 1
    replay = bus.subscribe(["gps.raw"], "vidhi.g3", from_beginning=True).poll(100)
    assert [m["n"] for _, m in replay] == [0, 1, 2, 3]
    bus.publish("gps.raw", "x", {"bad": object()})  # non-JSON is dropped, not raised
    assert s1.poll(10) == []


def test_memory_bus_threaded_publishers():
    bus = MemoryBus()
    sub = bus.subscribe(["t"], "g")
    threads = [threading.Thread(target=lambda k=k: [bus.publish("t", str(k), {"i": i})
                                                    for i in range(200)]) for k in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    got = []
    while True:
        batch = sub.poll(50)
        if not batch:
            break
        got.extend(batch)
    assert len(got) == 800


def test_run_app_dispatches_ticks_and_survives_errors():
    bus = MemoryBus()
    stop_ev = threading.Event()

    class App:
        def __init__(self):
            self.msgs, self.ticks = [], 0

        def on_message(self, topic, msg):
            if msg.get("boom"):
                raise RuntimeError("bad message")
            self.msgs.append(msg["i"])
            if len(self.msgs) == 2:
                stop_ev.set()

        def on_tick(self, now_ms):
            self.ticks += 1

    app = App()
    th = threading.Thread(target=run_app, args=(app, bus, ["in"], "g", 20),
                          kwargs={"stop_event": stop_ev})
    th.start()
    import time
    time.sleep(0.1)
    bus.publish("in", "k", {"i": 1})
    bus.publish("in", "k", {"boom": True})
    bus.publish("in", "k", {"i": 2})
    th.join(5)
    assert not th.is_alive()
    assert app.msgs == [1, 2] and app.ticks >= 1


# ---- config / sim / trace -------------------------------------------------
def test_config_prefixing_and_defaults():
    cfg = load_config({"ROLE": "dispatcher", "TOPIC_PREFIX": "vidhi",
                       "KAFKA_PASSWORD": "s3cret", "SIM_SPEED": "fast"})
    assert cfg.topic("gps.raw") == "vidhi.gps.raw"
    assert cfg.topic("vidhi.gps.raw") == "vidhi.gps.raw"
    assert cfg.short_topic("vidhi.gps.raw") == "gps.raw"
    assert cfg.group_id == "vidhi.dispatcher"
    assert cfg.sim_speed == 4.0  # invalid -> default
    assert "s3cret" not in repr(cfg) and "KAFKA_PASSWORD" not in cfg.env
    assert load_config({"ROLE": "gen", "KAFKA_GROUP_ID": "mygrp"}).group_id == "vidhi.mygrp"
    assert load_config({"KAFKA_GROUP_ID": "vidhi.x"}).group_id == "vidhi.x"
    c2 = cfg.for_role("slaguard")
    assert c2.role == "slaguard" and c2.group_id == "vidhi.slaguard"
    assert load_config({"IN_TOPICS": "a, b,"}).topics_in(["z"]) == ["a", "b"]
    assert load_config({"PORT": "9000"}).bridge_port == 9000


def test_sim_and_trace():
    assert parse_iso_ms(iso_utc(NOW)) == NOW
    assert parse_iso_ms("garbage") is None
    assert make_rng(42, "a").random() == make_rng(42, "a").random()
    msg = {"trace": [{"stage": "gen", "ts_ms": 1000}, "junk"]}
    add_hop(msg, "fleetstate", 1400)
    assert msg["trace"] == [{"stage": "gen", "ts_ms": 1000}, {"stage": "fleetstate", "ts_ms": 1400}]
    assert latency_ms(msg, 1500) == 500


def test_echo_role():
    from apps.echo import build
    from apps.main import build_role
    bus = MemoryBus()
    cfg = load_config({"ROLE": "echo", "BUS": "memory"})
    app, ins, outs, _ = build_role(cfg, bus)
    assert ins == ["gps.raw"] and outs == ["fleet.state"]
    sub = bus.subscribe(["fleet.state"], "chk")
    app.on_message("gps.raw", {"vanId": "VAN-01", "trace": []})
    (_, out), = sub.poll(100)
    assert out["echo"] is True and out["trace"][-1]["stage"] == "echo"
    assert build(cfg)[0].out_topics == ["fleet.state"]


def test_clear_for_expired_event_does_not_end_newer_event_in_same_zone():
    """A scenario rain expiring must not wipe a dashboard rain injected meanwhile."""
    t = default_sim_start_ms(18.0, 1_800_000_000_000)
    ts = TrafficState()
    ts.apply({"kind": "rain", "eventId": "OLD", "durationMin": 5, "simTs": iso_utc(t)}, t)
    ts.apply({"kind": "rain", "eventId": "NEW", "durationMin": 12, "simTs": iso_utc(t)}, t)
    assert [e.event_id for e in ts.expire(t + 6 * MIN_MS)] == ["OLD"]
    # the echo of OLD's clear arrives after OLD already expired locally -> no-op
    assert ts.apply({"kind": "clear", "eventId": "OLD", "zoneId": "CITY"}, t + 6 * MIN_MS) is None
    assert "NEW" in ts.events
    # an id-less clear still ends everything in the zone
    assert ts.apply({"kind": "clear", "zoneId": "CITY"}, t + 6 * MIN_MS).event_id == "NEW"


def test_received_event_is_active_even_if_producer_clock_runs_ahead():
    t = default_sim_start_ms(18.0, 1_800_000_000_000)
    ts = TrafficState()
    ev = ts.apply({"kind": "jam", "eventId": "J", "zoneId": "SILK_BOARD", "durationMin": 15,
                   "simTs": iso_utc(t + 20_000)}, t)
    assert ev.active(t) and ev.until_ms == t + 15 * MIN_MS  # duration runs from local start
