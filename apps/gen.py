"""ROLE=gen: the Condense Custom Input Connector, i.e. the simulated dark store.

gen is the time leader and the only source of "physical" truth in the pipeline:

* **orders**   - a warm start of ~12 open orders, then Poisson arrivals shaped by a
                 peak curve, dropped into the lib.zones neighbourhoods  -> orders.raw
* **vans**     - VAN_COUNT vans move along straight segments using the SAME travel
                 model as the dispatcher (lib.travel), follow the latest
                 dispatch.plan for them (closed loop), dwell `serviceMin` at each stop
                 and then emit {"type": "delivered"}                     -> orders.raw
* **gps**      - one ping per van per wall second                         -> gps.raw
* **traffic**  - the scripted demo timeline (or seeded random events)     -> traffic.raw
                 and explicit "clear" messages when events expire.
                 Every traffic.raw message (ours and dashboard injects) is applied to
                 van speeds; a breakdown freezes that van.

Sim time runs SIM_SPEED x wall time (lib.sim.SimClock) and is stamped as simTs on
every message so the other processes can follow it.
"""
from __future__ import annotations

import logging
import math
from dataclasses import dataclass, field
from typing import Optional

from lib import travel, zones
from lib.config import Config
from lib.geo import bearing_deg, haversine_km, interpolate, move_toward
from lib.sim import MIN_MS, SimClock, iso_utc, make_rng, parse_iso_ms, stamp
from lib.trace import add_hop
from lib.travel import ROAD_FACTOR, TrafficState

log = logging.getLogger("dabba.gen")

STAGE = "gen"
DEFAULT_IN = ["traffic.raw", "dispatch.plan"]
DEFAULT_OUT = ["gps.raw", "orders.raw", "traffic.raw"]  # positional: gps, orders, traffic

GPS_PERIOD_MS = 1000          # wall ms between pings per van
GPS_SLACK_MS = 60             # tolerate tick jitter when deciding to ping
MAX_SUBSTEP_MS = 15_000       # sim ms per movement sub-step (keeps speed lookups local)
MAX_CATCHUP_MS = 5 * MIN_MS   # after a stall, never teleport vans more than this
ARRIVE_KM = 0.005             # 5 m counts as "at the stop"
SPEED_NOISE = 0.10            # +/-10 % seeded per-van, per-leg speed noise

WARM_ORDERS = 12
EXPRESS_SHARE = 0.2
EXPRESS_PROMISE_MIN = 30.0
STANDARD_PROMISE_MIN = (60.0, 120.0)
# SCENARIO=demo compresses the evening into a 12-minute loop, so it uses
# quick-commerce promise windows (dark-store "30-minute" / "within the hour"
# slots) and a warm start whose orders were placed a while ago. Both arms see
# exactly the same orders and promises.
DEMO_STANDARD_PROMISE_MIN = (35.0, 70.0)
DEMO_WARM_LEFT_MIN = {"express": (12.0, 22.0), "standard": (22.0, 50.0)}
WARM_LEFT_MIN = {"express": (15.0, 28.0), "standard": (35.0, 100.0)}
DEMO_TIGHT_PROMISE_MIN = 22.0  # the T+3 "tight" express order to Koramangala 5th Block
DEMO_BEHIND_JAM_PROMISE_MIN = 25.0  # the T+4.5 express pair behind Silk Board
DEMO_BREAKDOWN_MIN = 20.0       # T+12 VAN-04 breakdown (long enough that waiting it out breaks promises)
MAX_OPEN_PER_VAN = 15          # back-pressure if nobody is delivering (dispatcher down)
ORDER_RETENTION_MS = 4 * 60 * MIN_MS

# Demo timeline: (sim minutes from loop start, action). See CONTRACT "Demo scenario".
DEMO_SCRIPT = (
    (3.0, "express_kor5"),
    (4.5, "express_btm"),      # drops behind Silk Board, assigned just before the jam
    (6.0, "jam_silk_board"),
    (12.0, "breakdown_van04"),
    (18.0, "rain"),
)
# SCENARIO=random: mean sim minutes between events of each kind (exponential gaps).
RANDOM_MEAN_GAP_MIN = {"jam": 10.0, "breakdown": 35.0, "rain": 50.0}


def van_id(i: int) -> str:
    return f"VAN-{i:02d}"


def _finite(value) -> Optional[float]:
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def _valid_latlon(lat, lon) -> Optional[tuple[float, float]]:
    lat, lon = _finite(lat), _finite(lon)
    if lat is None or lon is None or not (-90 <= lat <= 90 and -180 <= lon <= 180):
        return None
    return lat, lon


def time_of_day_multiplier(hour_ist: float) -> float:
    """Demand shape over a day (0.15..1.0): lunch bump at 13:00, dinner peak at 20:00."""
    dinner = math.exp(-((hour_ist - 20.0) / 1.5) ** 2)
    lunch = 0.6 * math.exp(-((hour_ist - 13.0) / 1.5) ** 2)
    base = 0.45 if 7.0 <= hour_ist < 23.0 else 0.15
    return min(1.0, base + 0.55 * max(dinner, lunch))


def loop_phase_multiplier(phase: float) -> float:
    """Demand shape over one demo loop (0.4..1.0): every loop opens in the evening
    rush (1.0), eases off mid-loop so the backlog can drain, and ramps back up into
    the next loop's rush. Starting at the peak makes the first few minutes of a demo
    show the fleet under real pressure."""
    phase = min(1.0, max(0.0, phase))
    return 0.7 + 0.3 * math.cos(2.0 * math.pi * phase)


@dataclass
class Van:
    van_id: str
    lat: float
    lon: float
    stops: list = field(default_factory=list)   # [{"orderId","lat","lon","area"}] in plan order
    status: str = "idle"                        # driving | at_stop | idle | breakdown
    dwell_stop: Optional[dict] = None           # stop being served right now
    dwell_left_ms: float = 0.0
    noise: float = 1.0
    noise_key: Optional[str] = None             # target the noise was drawn for
    speed_kmh: float = 0.0
    heading: float = 0.0
    seq: int = 0
    plan_version: int = -1
    plan_ts_ms: int = 0
    km: float = 0.0
    delivered: int = 0

    @property
    def next_order_id(self) -> Optional[str]:
        if self.dwell_stop:
            return self.dwell_stop["orderId"]
        return self.stops[0]["orderId"] if self.stops else None


class GenApp:
    def __init__(self, cfg: Config, out_topics: Optional[list[str]] = None,
                 clock: Optional[SimClock] = None) -> None:
        self.cfg = cfg
        self.bus = None
        self.clock = clock or SimClock(cfg.sim_speed)
        out = list(out_topics or DEFAULT_OUT)
        if len(out) < 3:
            log.warning("OUT_TOPICS needs gps,orders,traffic; got %s - using defaults", out)
            out = list(DEFAULT_OUT)
        self.t_gps, self.t_orders, self.t_traffic = out[0], out[1], out[2]

        seed = cfg.seed
        self.rng_orders = make_rng(seed, "orders")
        self.rng_noise = make_rng(seed, "noise")
        self.rng_scenario = make_rng(seed, "scenario")
        self.rng_fleet = make_rng(seed, "fleet")
        self.rng_arrivals = make_rng(seed, "arrivals")
        self.next_arrival: Optional[int] = None    # sim ms of the next candidate arrival

        self.traffic = TrafficState()
        self.vans: dict[str, Van] = {}
        self.orders: dict[str, dict] = {}       # orderId -> {serviceMin, items, promise_ms, ...}
        self.delivered_ids: set[str] = set()
        self._order_seq = 1001
        self._event_seq = 0
        self._last_sim: Optional[int] = None
        self._last_gps_wall = 0
        self._started = False
        self._backpressure_logged = False
        self.stats = {"orders": 0, "delivered": 0, "late": 0, "plans": 0, "stale_plans": 0,
                      "traffic": 0, "gps": 0}

        # scenario bookkeeping
        self.loop_ms = max(MIN_MS, int(cfg.scenario_loop_min * 60_000 * cfg.sim_speed))
        self.loop_start = 0
        self.loop_idx = 0
        self.script_pos = 0
        self.next_random: dict[str, int] = {}

        self._init_fleet()

    # ------------------------------------------------------------------ setup
    def attach(self, bus) -> None:
        self.bus = bus

    def _init_fleet(self) -> None:
        """Warm fleet: vans part-way between the hub and a random neighbourhood, as if
        returning from earlier runs. Without a plan they head back to the hub."""
        n = max(1, int(self.cfg.van_count))
        for i in range(1, n + 1):
            area = self.rng_fleet.choice(zones.DROP_AREAS)
            frac = self.rng_fleet.uniform(0.15, 0.7)
            lat, lon = interpolate(zones.HUB_LAT, zones.HUB_LON, area["lat"], area["lon"], frac)
            self.vans[van_id(i)] = Van(van_id(i), round(lat, 6), round(lon, 6))

    def on_start(self, now_ms: int) -> None:
        self._start(now_ms)

    def _start(self, now_ms: int) -> None:
        if self._started:
            return
        self._started = True
        sim = self.clock.now_ms()
        self._last_sim = sim
        self.loop_start = sim
        if self.cfg.scenario == "random":
            for kind, gap in RANDOM_MEAN_GAP_MIN.items():
                self.next_random[kind] = sim + int(self.rng_scenario.expovariate(1.0 / gap) * MIN_MS)
        log.info("gen started: %d vans, scenario=%s, sim speed x%g, sim start %s, loop %.1f sim-min",
                 len(self.vans), self.cfg.scenario, self.clock.speed, iso_utc(sim),
                 self.loop_ms / MIN_MS)
        self._warm_orders(sim)
        self._spawn_until(sim)  # schedules the first arrival
        self._emit_gps(now_ms, sim)

    def _warm_orders(self, sim: int) -> None:
        """~12 orders already open at T+0 (placed earlier, so less time left)."""
        windows = DEMO_WARM_LEFT_MIN if self.cfg.scenario == "demo" else WARM_LEFT_MIN
        for _ in range(WARM_ORDERS):
            express = self.rng_orders.random() < EXPRESS_SHARE
            left = self.rng_orders.uniform(*windows["express" if express else "standard"])
            self._new_order(sim, priority="express" if express else "standard",
                            promise_min=left, warm=True)

    # ------------------------------------------------------------- publishing
    def _publish(self, topic: str, key: str, msg: dict, sim_ms: int) -> None:
        stamp(msg, sim_ms=sim_ms)
        add_hop(msg, STAGE)
        if self.bus is None:
            log.debug("no bus attached; dropping %s", topic)
            return
        self.bus.publish(topic, key, msg)

    def _new_order(self, sim: int, area: Optional[str] = None, priority: Optional[str] = None,
                   promise_min: Optional[float] = None, warm: bool = False) -> Optional[str]:
        rng = self.rng_orders
        open_orders = sum(1 for o in self.orders.values() if not o["delivered"])
        if open_orders >= MAX_OPEN_PER_VAN * len(self.vans):
            if not self._backpressure_logged:
                log.warning("%d open orders - pausing new orders until deliveries resume",
                            open_orders)
                self._backpressure_logged = True
            return None
        self._backpressure_logged = False
        drop = zones.random_drop(rng, area=area)
        if priority not in ("express", "standard"):
            priority = "express" if rng.random() < EXPRESS_SHARE else "standard"
        express = priority == "express"
        if promise_min is None:
            std = DEMO_STANDARD_PROMISE_MIN if self.cfg.scenario == "demo" else STANDARD_PROMISE_MIN
            promise_min = EXPRESS_PROMISE_MIN if express else rng.uniform(*std)
        items = rng.randint(1, 3) if express else rng.randint(1, 8)
        service = rng.choice((2, 3, 3, 4))
        oid = f"ORD-{self._order_seq}"
        self._order_seq += 1
        promise = int(sim + promise_min * MIN_MS)
        msg = {"type": "order", "orderId": oid, "hubId": zones.HUB_ID,
               "drop": {"lat": drop["lat"], "lon": drop["lon"], "area": drop["area"],
                        "areaId": drop["areaId"]},
               "items": items, "priority": priority, "promiseBy": iso_utc(promise),
               "serviceMin": service}
        if warm:
            msg["warm"] = True
        self.orders[oid] = {"orderId": oid, "serviceMin": service, "items": items,
                            "priority": priority, "promise_ms": promise, "created_ms": sim,
                            "area": drop["area"], "delivered": False}
        self.stats["orders"] += 1
        self._publish(self.t_orders, oid, msg, sim)
        log.debug("order %s %s -> %s (%d items, promise %.0f min)", oid, priority,
                  drop["area"], items, promise_min)
        return oid

    def _publish_traffic(self, sim: int, kind: str, zone_id: str, factor: float,
                         duration_min: float, van: Optional[str] = None,
                         label: Optional[str] = None) -> dict:
        self._event_seq += 1
        polygon = zones.HOTSPOTS[zone_id]["polygon"] if zone_id in zones.HOTSPOTS else None
        msg = {"type": "traffic", "eventId": f"TRF-{self._event_seq}", "kind": kind,
               "zoneId": zone_id, "label": label or zones.zone_label(zone_id),
               "polygon": polygon if kind == "jam" else None, "vanId": van,
               "speedFactor": factor, "durationMin": duration_min,
               "until": iso_utc(int(sim + duration_min * MIN_MS)), "source": "scenario"}
        self._publish(self.t_traffic, zone_id, msg, sim)
        # Apply locally right away; the copy that comes back on traffic.raw is idempotent.
        self.traffic.apply(msg, sim)
        log.info("scenario %s %s: %s (x%.2f, %.0f min)", msg["eventId"], kind, msg["label"],
                 factor, duration_min)
        return msg

    def _emit_gps(self, wall: int, sim: int) -> None:
        self._last_gps_wall = wall
        for van in self.vans.values():
            van.seq += 1
            msg = {"type": "gps", "vanId": van.van_id, "lat": round(van.lat, 6),
                   "lon": round(van.lon, 6), "speedKmh": round(van.speed_kmh, 1),
                   "headingDeg": int(round(van.heading)) % 360, "status": van.status,
                   "nextOrderId": van.next_order_id, "loadItems": self._load(van),
                   "seq": van.seq}
            self._publish(self.t_gps, van.van_id, msg, sim)
        self.stats["gps"] += len(self.vans)

    def _load(self, van: Van) -> int:
        stops = list(van.stops) + ([van.dwell_stop] if van.dwell_stop else [])
        return sum(int(self.orders.get(s["orderId"], {}).get("items", 0)) for s in stops)

    # ---------------------------------------------------------------- inbound
    def on_message(self, topic: str, msg: dict) -> None:
        if not isinstance(msg, dict):
            return
        if topic.endswith("dispatch.plan") or ("stops" in msg and "vanId" in msg):
            self._apply_plan(msg)
        elif topic.endswith("traffic.raw") or msg.get("type") == "traffic":
            self._apply_traffic(msg)
        else:
            log.debug("ignoring message on %s", topic)

    def _apply_plan(self, msg: dict) -> None:
        van = self.vans.get(str(msg.get("vanId") or ""))
        if van is None:
            log.debug("plan for unknown van %r ignored", msg.get("vanId"))
            return
        stops = msg.get("stops")
        if not isinstance(stops, list):
            log.warning("plan for %s has no stops list; skipped", van.van_id)
            return
        try:
            version = int(msg.get("planVersion"))
        except (TypeError, ValueError):
            version = -1
        ts_ms = parse_iso_ms(msg.get("ts")) or 0
        # Stale = not newer by version AND not newer by wall time. (A lower version
        # with a newer ts means the dispatcher restarted, so we accept it.) A plan
        # without a usable version cannot be ordered, so it is simply applied.
        if 0 <= version <= van.plan_version and ts_ms <= van.plan_ts_ms:
            self.stats["stale_plans"] += 1
            return

        def seq_of(s):
            v = _finite(s.get("seq")) if isinstance(s, dict) else None
            return v if v is not None else math.inf

        busy = van.dwell_stop["orderId"] if van.dwell_stop else None
        parsed, seen = [], set()
        for s in sorted((s for s in stops if isinstance(s, dict)), key=seq_of):
            oid = s.get("orderId")
            pos = _valid_latlon(s.get("lat"), s.get("lon"))
            if not isinstance(oid, str) or not oid or pos is None:
                log.debug("bad stop in plan for %s: %r", van.van_id, s)
                continue
            if oid in self.delivered_ids or oid == busy or oid in seen:
                continue
            seen.add(oid)
            parsed.append({"orderId": oid, "lat": pos[0], "lon": pos[1],
                           "area": str(s.get("area") or "")})
        van.stops = parsed
        van.plan_version, van.plan_ts_ms = version, max(ts_ms, van.plan_ts_ms)
        # An order belongs to exactly one van: the latest plan that mentions it wins.
        for other in self.vans.values():
            if other is not van and other.stops:
                other.stops = [s for s in other.stops if s["orderId"] not in seen]
        self.stats["plans"] += 1
        log.debug("plan v%s for %s: %s", version, van.van_id, [s["orderId"] for s in parsed])

    def _apply_traffic(self, msg: dict) -> None:
        sim = self.clock.now_ms()
        kind = str(msg.get("kind") or "").lower()
        m = dict(msg)
        if kind in ("jam", "rain", "breakdown"):
            # Injected events may carry a simTs from a lagging clock: if the event would
            # already be over (or start far in the future), start it now instead.
            start = parse_iso_ms(m.get("simTs"))
            until = parse_iso_ms(m.get("until"))
            dur = _finite(m.get("durationMin"))
            if start is not None and until is not None and dur is None:
                dur = (until - start) / MIN_MS
            end = until if until is not None else (
                start + (dur or 15.0) * MIN_MS if start is not None else None)
            if start is None or end is None or end <= sim or start > sim + MIN_MS:
                m["simTs"] = iso_utc(sim)
                m["durationMin"] = dur if dur and dur > 0 else 15.0
                m.pop("until", None)
        known = str(m.get("eventId") or "") in self.traffic.events
        ev = self.traffic.apply(m, sim)
        if ev is None:
            if kind not in ("clear",):
                log.warning("ignoring invalid traffic event %r", msg.get("eventId"))
            return
        self.stats["traffic"] += 1
        if kind == "clear":
            log.info("traffic cleared: %s (%s)", ev.event_id, ev.label)
        elif not known:
            log.info("traffic %s %s from %s: %s x%.2f until %s", ev.event_id, ev.kind,
                     ev.source, ev.label, ev.speed_factor, iso_utc(ev.until_ms))

    # ------------------------------------------------------------------- tick
    def on_tick(self, now_ms: int) -> None:
        if not self._started:
            self._start(now_ms)
        sim = self.clock.now_ms()
        last = self._last_sim if self._last_sim is not None else sim
        dt = min(max(0, sim - last), MAX_CATCHUP_MS)
        t0 = sim - dt
        self._last_sim = sim

        self._run_scenario(sim)
        self._spawn_until(sim)
        # Advance vans in small sub-steps so speed/traffic lookups stay local.
        t = t0
        while t < sim:
            step = min(MAX_SUBSTEP_MS, sim - t)
            for van in self.vans.values():
                self._advance(van, t, step)
            t += step
        self._expire_traffic(sim)
        if now_ms - self._last_gps_wall >= GPS_PERIOD_MS - GPS_SLACK_MS:
            self._emit_gps(now_ms, sim)
        self._prune(sim)

    def _demand_mult(self, t: int) -> float:
        if self.cfg.scenario == "demo":
            return loop_phase_multiplier(((t - self.loop_start) % self.loop_ms) / self.loop_ms)
        return time_of_day_multiplier(self.clock.hour_ist(t))

    def _spawn_until(self, t_end: int) -> None:
        """Poisson arrivals at ORDER_RATE_PER_MIN x demand curve, generated by thinning
        on their own RNG stream in sim time. Arrival times and order contents depend
        only on SEED, not on how wall-clock ticks happen to slice sim time, so the
        same seed replays the same evening (and the scripted demo beats line up)."""
        rate = float(self.cfg.order_rate_per_min)
        if rate <= 0:
            return
        if self.next_arrival is None:
            self.next_arrival = int(t_end + self.rng_arrivals.expovariate(rate) * MIN_MS)
            return
        if self.next_arrival < t_end - MAX_CATCHUP_MS:  # after a stall: no order burst
            self.next_arrival = t_end - MAX_CATCHUP_MS
        while self.next_arrival <= t_end:
            t = self.next_arrival
            self.next_arrival = int(t + max(1.0, self.rng_arrivals.expovariate(rate) * MIN_MS))
            if self.rng_arrivals.random() < self._demand_mult(t):
                self._new_order(t)

    def _run_scenario(self, sim: int) -> None:
        if self.cfg.scenario == "random":
            self._run_random(sim)
            return
        while sim >= self.loop_start + self.loop_ms:
            self.loop_start += self.loop_ms
            self.loop_idx += 1
            self.script_pos = 0
            log.info("demo loop %d starts at sim %s", self.loop_idx, iso_utc(self.loop_start))
        elapsed_min = (sim - self.loop_start) / MIN_MS
        while self.script_pos < len(DEMO_SCRIPT) and DEMO_SCRIPT[self.script_pos][0] <= elapsed_min:
            # arrivals due before this beat come first, so order ids/contents stay in time order
            self._spawn_until(int(self.loop_start + DEMO_SCRIPT[self.script_pos][0] * MIN_MS))
            self._fire(DEMO_SCRIPT[self.script_pos][1], sim)
            self.script_pos += 1

    def _fire(self, action: str, sim: int) -> None:
        if action == "express_kor5":
            oid = self._new_order(sim, area="KOR_5", priority="express",
                                  promise_min=DEMO_TIGHT_PROMISE_MIN)
            log.info("scenario: tight express order %s to Koramangala 5th Block", oid)
        elif action == "express_btm":
            # Two express drops on the far side of Silk Board: legs from the HSR side
            # run straight through the junction, so the T+6 jam visibly threatens them
            # (vans coming from Koramangala can still reach them around it).
            for area in ("BTM_1", "MADIWALA"):
                oid = self._new_order(sim, area=area, priority="express",
                                      promise_min=DEMO_BEHIND_JAM_PROMISE_MIN)
                log.info("scenario: express order %s to %s", oid, zones.zone_label(area))
        elif action == "jam_silk_board":
            self._publish_traffic(sim, "jam", "SILK_BOARD", 0.3, 15.0)
        elif action == "breakdown_van04":
            vid = "VAN-04" if "VAN-04" in self.vans else list(self.vans)[-1]
            self._breakdown(sim, vid, DEMO_BREAKDOWN_MIN)
        elif action == "rain":
            self._publish_traffic(sim, "rain", "CITY", travel.RAIN_FACTOR, 12.0,
                                  label="Heavy rain (city-wide)")

    def _breakdown(self, sim: int, vid: str, minutes: float) -> None:
        van = self.vans[vid]
        near = zones.zone_label(zones.zone_of(van.lat, van.lon))
        self._publish_traffic(sim, "breakdown", zones.zone_of(van.lat, van.lon), 0.0, minutes,
                              van=vid, label=f"{vid} breakdown near {near}")

    def _run_random(self, sim: int) -> None:
        rng = self.rng_scenario
        for kind, due in list(self.next_random.items()):
            if sim < due:
                continue
            gap = RANDOM_MEAN_GAP_MIN[kind]
            self.next_random[kind] = sim + int(rng.expovariate(1.0 / gap) * MIN_MS)
            if kind == "jam":
                zone = rng.choice(sorted(zones.HOTSPOTS))
                self._publish_traffic(sim, "jam", zone, round(rng.uniform(0.25, 0.5), 2),
                                      round(rng.uniform(8, 20)))
            elif kind == "rain":
                self._publish_traffic(sim, "rain", "CITY", travel.RAIN_FACTOR,
                                      round(rng.uniform(8, 20)), label="Heavy rain (city-wide)")
            elif kind == "breakdown":
                self._breakdown(sim, rng.choice(sorted(self.vans)), round(rng.uniform(5, 12)))

    def _expire_traffic(self, sim: int) -> None:
        """Drop ended events and announce them, so every consumer sees the end."""
        for ev in self.traffic.expire(sim):
            msg = {"type": "traffic", "eventId": ev.event_id, "kind": "clear",
                   "zoneId": ev.zone_id, "label": ev.label, "polygon": None,
                   "vanId": ev.van_id, "speedFactor": 1.0, "durationMin": 0,
                   "until": iso_utc(sim), "source": ev.source, "reason": "expired"}
            self._publish(self.t_traffic, ev.zone_id, msg, sim)
            log.info("traffic %s (%s) ended", ev.event_id, ev.label)

    # -------------------------------------------------------------- movement
    def _advance(self, van: Van, t: int, dt_ms: float) -> None:
        """Move one van through `dt_ms` of sim time starting at sim `t`."""
        if self.traffic.breakdown_until(van.van_id, t) is not None:
            van.status, van.speed_kmh = "breakdown", 0.0   # frozen, dwell paused too
            return
        left = float(dt_ms)
        for _ in range(64):  # bounded: each pass consumes time or changes state
            if left <= 1e-6:
                break
            if van.dwell_stop is not None:
                van.status, van.speed_kmh = "at_stop", 0.0
                use = min(left, van.dwell_left_ms)
                van.dwell_left_ms -= use
                left -= use
                t += use
                if van.dwell_left_ms <= 1e-6:
                    self._deliver(van, int(t))
                continue

            target = van.stops[0] if van.stops else None
            tlat, tlon = (target["lat"], target["lon"]) if target else (zones.HUB_LAT, zones.HUB_LON)
            if haversine_km(van.lat, van.lon, tlat, tlon) <= ARRIVE_KM:
                van.lat, van.lon = tlat, tlon
                if target is None:
                    van.status, van.speed_kmh = "idle", 0.0  # parked at the hub
                    break
                van.stops.pop(0)
                van.dwell_stop = target
                svc = self.orders.get(target["orderId"], {}).get("serviceMin", 3)
                van.dwell_left_ms = float(svc) * MIN_MS
                continue

            key = target["orderId"] if target else "HUB"
            if van.noise_key != key:  # fresh +/-10 % noise per leg
                van.noise_key = key
                van.noise = 1.0 + self.rng_noise.uniform(-SPEED_NOISE, SPEED_NOISE)
            road = travel.road_speed_kmh(van.lat, van.lon, int(t), self.traffic) * van.noise
            crow = max(road / ROAD_FACTOR, 0.05)
            nlat, nlon, arrived = move_toward(van.lat, van.lon, tlat, tlon,
                                              crow * left / 3_600_000.0)
            moved = haversine_km(van.lat, van.lon, nlat, nlon)
            used = min(left, moved / crow * 3_600_000.0) if arrived else left
            if moved > 0:
                van.heading = bearing_deg(van.lat, van.lon, nlat, nlon)
            van.lat, van.lon = nlat, nlon
            van.km += moved * ROAD_FACTOR
            van.status, van.speed_kmh = "driving", road
            left -= max(used, 1e-3)
            t += used

    def _deliver(self, van: Van, sim: int) -> None:
        stop = van.dwell_stop
        van.dwell_stop, van.dwell_left_ms = None, 0.0
        if stop is None:
            return
        oid = stop["orderId"]
        self.delivered_ids.add(oid)
        for other in self.vans.values():  # in case a stale plan still lists it elsewhere
            other.stops = [s for s in other.stops if s["orderId"] != oid]
        van.delivered += 1
        order = self.orders.get(oid)
        msg = {"type": "delivered", "orderId": oid, "vanId": van.van_id, "hubId": zones.HUB_ID,
               "lat": round(van.lat, 6), "lon": round(van.lon, 6), "area": stop.get("area", "")}
        if order is not None:
            order["delivered"], order["delivered_ms"] = True, sim
            late = (sim - order["promise_ms"]) / MIN_MS
            msg.update({"promiseBy": iso_utc(order["promise_ms"]), "onTime": late <= 0,
                        "lateMin": round(max(0.0, late), 1), "priority": order["priority"]})
            msg["area"] = msg["area"] or order["area"]
            if late > 0:
                self.stats["late"] += 1
        self.stats["delivered"] += 1
        self._publish(self.t_orders, oid, msg, sim)
        log.info("%s delivered %s%s", van.van_id, oid,
                 "" if msg.get("onTime", True) else f" ({msg['lateMin']} min late)")

    def _prune(self, sim: int) -> None:
        if len(self.orders) < 500:
            return
        old = [oid for oid, o in self.orders.items()
               if o["delivered"] and sim - o.get("delivered_ms", sim) > ORDER_RETENTION_MS]
        for oid in old:
            self.orders.pop(oid, None)
            self.delivered_ids.discard(oid)

    def on_stop(self) -> None:
        log.info("gen stopping: %s", self.stats)


def build(cfg: Config):
    in_topics = cfg.topics_in(DEFAULT_IN)
    out_topics = cfg.topics_out(DEFAULT_OUT)
    tick_ms = min(int(cfg.tick_ms), GPS_PERIOD_MS)  # gps.raw needs >= 1 tick per wall second
    return GenApp(cfg, out_topics), in_topics, out_topics, tick_ms
