"""ROLE=fleetstate: Condense Custom Transform gps.raw (+ traffic.raw) -> fleet.state.

Keeps one record per van and enriches each GPS ping with:

* zoneId              lib.zones.zone_of (hotspot / HUB / nearest neighbourhood)
* emaSpeedKmh         exponential moving average of the reported speed
* trafficFactor       min speed factor of active traffic events covering the van
* activeEvents        ids of those events, plus a breakdown event for this van
* pipelineLatencyMs   wall ms from the first trace hop (gen) to this stage

Out-of-order or duplicate pings (seq <= last seq) are dropped; a large backwards
jump in seq is treated as a gen restart and accepted.

A fleet.state message is emitted when something meaningful changes (status, zone,
traffic, next order, load, or >= 20 m of movement) and otherwise as a heartbeat
every 2 wall seconds per van, so late-joining consumers always converge.
"""
from __future__ import annotations

import logging
import math
from dataclasses import dataclass, field
from typing import Optional

from lib import zones
from lib.config import Config
from lib.geo import haversine_km
from lib.sim import SimClock, parse_iso_ms, stamp, wall_ms
from lib.trace import carry, latency_ms
from lib.travel import ROAD_FACTOR, TrafficState

log = logging.getLogger("dabba.fleetstate")

STAGE = "fleetstate"
DEFAULT_IN = ["gps.raw", "traffic.raw"]
DEFAULT_OUT = ["fleet.state"]

HEARTBEAT_MS = 2000           # re-emit each van at least this often (wall)
STALE_MS = 10_000             # no ping for this long -> "stale": true
FORGET_MS = 10 * 60_000       # stop heartbeating a van silent this long
MOVE_EMIT_KM = 0.02           # >= 20 m of movement counts as a change
EMA_ALPHA = 0.3
SEQ_RESET_GAP = 30            # seq this far behind the last one = gen restarted
STATUSES = ("driving", "at_stop", "idle", "breakdown")
MAX_ID_LEN = 64


def _finite(value) -> Optional[float]:
    if isinstance(value, bool):
        return None
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


@dataclass
class VanState:
    van_id: str
    lat: float = 0.0
    lon: float = 0.0
    speed_kmh: float = 0.0
    ema_speed_kmh: Optional[float] = None
    heading_deg: Optional[int] = None
    status: str = "idle"
    next_order_id: Optional[str] = None
    load_items: Optional[int] = None
    last_seq: Optional[int] = None
    last_sim_ms: Optional[int] = None
    last_gps_wall: int = 0
    latency_ms: Optional[int] = None
    trace: list = field(default_factory=list)   # trace of the last accepted ping
    # what was last emitted (for change detection)
    emitted_key: Optional[tuple] = None
    emitted_lat: Optional[float] = None
    emitted_lon: Optional[float] = None
    last_emit_wall: int = 0
    pings: int = 0


class FleetStateApp:
    def __init__(self, cfg: Config, out_topics: Optional[list[str]] = None,
                 clock: Optional[SimClock] = None, wall_fn=wall_ms) -> None:
        self.cfg = cfg
        self.bus = None
        self.clock = clock or SimClock(cfg.sim_speed)
        self.wall = wall_fn
        self.out_topics = list(out_topics or DEFAULT_OUT)
        self.traffic = TrafficState()
        self.vans: dict[str, VanState] = {}
        self.stats = {"gps": 0, "dropped_seq": 0, "invalid": 0, "emitted": 0, "traffic": 0}

    def attach(self, bus) -> None:
        self.bus = bus

    # ---------------------------------------------------------------- inbound
    def on_message(self, topic: str, msg: dict) -> None:
        if not isinstance(msg, dict):
            return
        if topic.endswith("traffic.raw") or msg.get("type") == "traffic":
            self._on_traffic(msg)
        elif topic.endswith("gps.raw") or msg.get("type") == "gps":
            self._on_gps(msg)

    def _on_traffic(self, msg: dict) -> None:
        ev = self.traffic.apply(msg, self.clock.now_ms())
        if ev is None and str(msg.get("kind") or "").lower() != "clear":
            self.stats["invalid"] += 1
            log.warning("ignoring invalid traffic event %r", msg.get("eventId"))
            return
        self.stats["traffic"] += 1
        # Vans affected by the change are re-emitted on the next tick (change detection).

    def _on_gps(self, msg: dict) -> None:
        vid = msg.get("vanId")
        lat, lon = _finite(msg.get("lat")), _finite(msg.get("lon"))
        if not isinstance(vid, str) or not vid or len(vid) > MAX_ID_LEN \
                or lat is None or lon is None or not (-90 <= lat <= 90 and -180 <= lon <= 180):
            self.stats["invalid"] += 1
            log.debug("invalid gps message skipped: vanId=%r", vid)
            return
        now = self.wall()
        seq_f = _finite(msg.get("seq"))
        seq = int(seq_f) if seq_f is not None else None
        st = self.vans.get(vid)
        if st is None:
            st = self.vans[vid] = VanState(vid)
            log.info("tracking new van %s", vid)
        elif seq is not None and st.last_seq is not None and seq <= st.last_seq:
            if st.last_seq - seq <= SEQ_RESET_GAP:
                self.stats["dropped_seq"] += 1
                return
            log.info("%s seq jumped back %d -> %d; assuming gen restart", vid, st.last_seq, seq)

        sim_ms = parse_iso_ms(msg.get("simTs"))
        if sim_ms is not None:
            self.clock.observe(sim_ms)   # gen is the sim-time leader

        speed = _finite(msg.get("speedKmh"))
        if speed is None or speed < 0:
            speed = self._derived_speed(st, lat, lon, sim_ms)
        speed = min(speed, 200.0)
        st.ema_speed_kmh = speed if st.ema_speed_kmh is None else \
            EMA_ALPHA * speed + (1 - EMA_ALPHA) * st.ema_speed_kmh

        status = msg.get("status")
        if status not in STATUSES:
            status = "driving" if speed >= 1.0 else "idle"
        heading = _finite(msg.get("headingDeg"))
        load = _finite(msg.get("loadItems"))
        nxt = msg.get("nextOrderId")

        st.lat, st.lon, st.speed_kmh, st.status = lat, lon, speed, status
        st.heading_deg = int(heading) % 360 if heading is not None else st.heading_deg
        st.load_items = int(load) if load is not None else st.load_items
        st.next_order_id = nxt if isinstance(nxt, str) and len(nxt) <= MAX_ID_LEN else None
        st.last_seq = seq if seq is not None else st.last_seq
        st.last_sim_ms = sim_ms if sim_ms is not None else st.last_sim_ms
        st.last_gps_wall = now
        st.latency_ms = latency_ms(msg, now)
        st.trace = msg.get("trace") if isinstance(msg.get("trace"), list) else []
        st.pings += 1
        self.stats["gps"] += 1
        self._maybe_emit(st, now, fresh=True)

    @staticmethod
    def _derived_speed(st: VanState, lat: float, lon: float, sim_ms: Optional[int]) -> float:
        """Fallback when a ping has no speed: road km over sim time since the last ping."""
        if st.last_sim_ms is None or sim_ms is None or sim_ms <= st.last_sim_ms:
            return 0.0
        hours = (sim_ms - st.last_sim_ms) / 3_600_000.0
        return haversine_km(st.lat, st.lon, lat, lon) * ROAD_FACTOR / hours

    # ------------------------------------------------------------------- tick
    def on_tick(self, now_ms: int) -> None:
        now = self.wall()
        self.traffic.expire(self.clock.now_ms())
        for st in list(self.vans.values()):
            if st.pings == 0:
                continue
            if now - st.last_gps_wall > FORGET_MS:
                log.info("van %s silent for %d s; no longer reported", st.van_id,
                         (now - st.last_gps_wall) // 1000)
                del self.vans[st.van_id]
                continue
            self._maybe_emit(st, now, fresh=False)

    # ---------------------------------------------------------------- output
    def _events_for(self, st: VanState, sim: int) -> tuple[float, list[str]]:
        factor = round(self.traffic.factor_at(st.lat, st.lon, sim), 3)
        events = self.traffic.events_at(st.lat, st.lon, sim)
        events += [ev.event_id for ev in self.traffic.active(sim)
                   if ev.kind == "breakdown" and ev.van_id == st.van_id]
        return factor, sorted(set(events))

    def _maybe_emit(self, st: VanState, now: int, fresh: bool) -> None:
        sim = self.clock.now_ms()
        zone = zones.zone_of(st.lat, st.lon)
        factor, events = self._events_for(st, sim)
        key = (st.status, zone, factor, tuple(events), st.next_order_id, st.load_items)
        moved = st.emitted_lat is None or \
            haversine_km(st.lat, st.lon, st.emitted_lat, st.emitted_lon) >= MOVE_EMIT_KM
        due = now - st.last_emit_wall >= HEARTBEAT_MS
        if not (due or key != st.emitted_key or (fresh and moved)):
            return
        out = {
            "vanId": st.van_id, "lat": round(st.lat, 6), "lon": round(st.lon, 6),
            "speedKmh": round(st.speed_kmh, 1), "emaSpeedKmh": round(st.ema_speed_kmh or 0.0, 1),
            "headingDeg": st.heading_deg, "status": st.status, "zoneId": zone,
            "zoneLabel": zones.zone_label(zone), "trafficFactor": factor,
            "activeEvents": events, "nextOrderId": st.next_order_id,
            "loadItems": st.load_items, "lastSeq": st.last_seq,
            "pipelineLatencyMs": st.latency_ms,
            "stale": now - st.last_gps_wall > STALE_MS,
            "heartbeat": not fresh,
        }
        # simTs: the ping's sim time for fresh updates, current sim time for heartbeats
        stamp(out, sim_ms=st.last_sim_ms if fresh and st.last_sim_ms is not None else sim)
        carry({"trace": st.trace}, out, STAGE, now)
        if self.bus is not None:
            for t in self.out_topics:
                self.bus.publish(t, st.van_id, out)
        st.emitted_key, st.emitted_lat, st.emitted_lon = key, st.lat, st.lon
        st.last_emit_wall = now
        self.stats["emitted"] += 1

    def on_stop(self) -> None:
        log.info("fleetstate stopping: %s", self.stats)


def build(cfg: Config):
    in_topics = cfg.topics_in(DEFAULT_IN)
    out_topics = [t for t in cfg.topics_out(DEFAULT_OUT) if t not in in_topics]
    tick_ms = min(int(cfg.tick_ms), 500)  # heartbeat / event-change resolution
    return FleetStateApp(cfg, out_topics), in_topics, out_topics, tick_ms
