"""Tests for apps/fleetstate.py: enrichment, seq ordering, change/heartbeat emission."""
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from apps.fleetstate import FleetStateApp, build  # noqa: E402
from lib.bus import MemoryBus  # noqa: E402
from lib.config import load_config  # noqa: E402
from lib.sim import SimClock, default_sim_start_ms, iso_utc  # noqa: E402

SIM0 = default_sim_start_ms(18.0, 1_795_000_000_000)
WALL0 = 1_795_000_000_000
SILK = (12.9177, 77.6238)


class Rig:
    def __init__(self):
        self.cfg = load_config({"ROLE": "fleetstate", "BUS": "memory"})
        self.wall = [WALL0]
        clock = SimClock(4, start_sim_ms=SIM0, wall_fn=lambda: self.wall[0])
        self.bus = MemoryBus("t")
        self.app = FleetStateApp(self.cfg, clock=clock, wall_fn=lambda: self.wall[0])
        self.app.attach(self.bus)
        self.seq = {}

    def gps(self, vid="VAN-01", lat=12.92, lon=77.64, speed=18.0, status="driving",
            seq=None, gen_lag_ms=150, **extra):
        if seq is None:
            seq = self.seq.get(vid, 0) + 1
        self.seq[vid] = max(seq, self.seq.get(vid, 0))
        sim = SIM0 + (self.wall[0] - WALL0) * 4
        msg = {"v": 1, "type": "gps", "vanId": vid, "lat": lat, "lon": lon, "speedKmh": speed,
               "headingDeg": 90, "status": status, "nextOrderId": "ORD-1", "loadItems": 4,
               "seq": seq, "ts": iso_utc(self.wall[0]), "simTs": iso_utc(sim),
               "trace": [{"stage": "gen", "ts_ms": self.wall[0] - gen_lag_ms}]}
        msg.update(extra)
        self.app.on_message("gps.raw", msg)

    def out(self):
        return self.bus.history("fleet.state")

    def step(self, ms):
        self.wall[0] += ms
        self.app.on_tick(self.wall[0])


def test_enriches_gps_into_fleet_state():
    r = Rig()
    r.gps(lat=SILK[0], lon=SILK[1], gen_lag_ms=420)
    (s,) = r.out()
    assert s["vanId"] == "VAN-01" and s["zoneId"] == "SILK_BOARD" and s["status"] == "driving"
    assert s["pipelineLatencyMs"] == 420 and s["lastSeq"] == 1
    assert s["trafficFactor"] == 1.0 and s["activeEvents"] == []
    assert [h["stage"] for h in s["trace"]] == ["gen", "fleetstate"]
    assert {"v", "ts", "simTs", "emaSpeedKmh", "speedKmh", "lat", "lon"} <= s.keys()


def test_traffic_events_cover_van_and_breakdown_listed():
    r = Rig()
    r.gps(lat=SILK[0], lon=SILK[1])
    sim = iso_utc(SIM0)
    r.app.on_message("traffic.raw", {"type": "traffic", "eventId": "TRF-1", "kind": "jam",
                                     "zoneId": "SILK_BOARD", "speedFactor": 0.3,
                                     "durationMin": 15, "simTs": sim})
    r.app.on_message("traffic.raw", {"type": "traffic", "eventId": "TRF-2", "kind": "breakdown",
                                     "vanId": "VAN-01", "durationMin": 10, "simTs": sim})
    r.step(500)  # change is noticed on the next tick even without a new ping
    s = r.out()[-1]
    assert s["trafficFactor"] == 0.3 and s["activeEvents"] == ["TRF-1", "TRF-2"]
    assert s["heartbeat"] is True
    r.app.on_message("traffic.raw", {"type": "traffic", "eventId": "TRF-1", "kind": "clear"})
    r.step(500)
    assert r.out()[-1]["activeEvents"] == ["TRF-2"] and r.out()[-1]["trafficFactor"] == 1.0
    # events expire by their own `until` (10 sim-min = 150 wall s at x4)
    r.wall[0] += 151_000
    r.gps(lat=SILK[0], lon=SILK[1])
    r.step(500)
    assert r.out()[-1]["activeEvents"] == []


def test_out_of_order_seq_dropped_and_restart_accepted():
    r = Rig()
    r.gps(seq=100, lat=12.920)
    r.wall[0] += 1000
    r.gps(seq=101, lat=12.921)
    r.gps(seq=99, lat=12.999)      # late duplicate: dropped
    r.gps(seq=101, lat=12.999)     # same seq: dropped
    assert r.app.vans["VAN-01"].lat == 12.921 and r.app.stats["dropped_seq"] == 2
    r.gps(seq=1, lat=12.930)       # far behind -> gen restarted
    assert r.app.vans["VAN-01"].last_seq == 1 and r.app.vans["VAN-01"].lat == 12.930


def test_emits_on_change_or_heartbeat_and_ema():
    r = Rig()
    r.gps(speed=10.0, status="idle", lat=12.9116, lon=77.6446)
    n = len(r.out())
    r.wall[0] += 1000
    r.gps(speed=10.0, status="idle", lat=12.9116, lon=77.6446)   # nothing changed
    assert len(r.out()) == n
    r.step(1000)                                                  # 2 s since last emit
    assert len(r.out()) == n + 1 and r.out()[-1]["heartbeat"] is True
    r.wall[0] += 100
    r.gps(speed=20.0, status="driving", lat=12.9116, lon=77.6446)  # status change
    s = r.out()[-1]
    assert s["status"] == "driving" and s["heartbeat"] is False
    assert abs(s["emaSpeedKmh"] - (0.3 * 20 + 0.7 * 10)) < 0.11
    r.wall[0] += 100
    r.gps(speed=20.0, status="driving", lat=12.9136, lon=77.6446)  # moved ~220 m
    assert len(r.out()) == n + 3
    # stale flag after 10 s silence; forgotten after 10 min
    r.step(11_000)
    assert r.out()[-1]["stale"] is True
    r.step(10 * 60_000)
    assert "VAN-01" not in r.app.vans


def test_bad_gps_skipped_and_missing_speed_derived():
    r = Rig()
    for bad in [{"vanId": 3, "lat": 1, "lon": 2}, {"vanId": "V", "lat": "x", "lon": 2},
                {"vanId": "V", "lat": 91, "lon": 2}, {"vanId": "V"}, {"vanId": "", "lat": 1, "lon": 1}]:
        r.app.on_message("gps.raw", bad)
    r.app.on_message("traffic.raw", {"kind": "jam", "eventId": "x", "zoneId": "NOWHERE"})
    assert r.out() == [] and r.app.stats["invalid"] == 6
    r.gps(lat=12.9100, lon=77.6400, speed=None, status="weird", seq=1)
    r.wall[0] += 1000                      # 4 sim-seconds later, ~111 m further
    r.gps(lat=12.9110, lon=77.6400, speed=None, status="weird", seq=2)
    s = r.out()[-1]
    assert 100 < s["speedKmh"] < 150 and s["status"] == "driving"


def test_build_defaults():
    cfg = load_config({"ROLE": "fleetstate", "TICK_MS": "1000"})
    app, ins, outs, tick = build(cfg)
    assert ins == ["gps.raw", "traffic.raw"] and outs == ["fleet.state"] and tick == 500
