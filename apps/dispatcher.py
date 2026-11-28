"""ROLE=dispatcher: the Dabba optimiser (Condense Custom Transform).

Consumes  orders.raw, traffic.raw, fleet.state
Produces  dispatch.plan (key vanId), kpi.compare (key hubId)

What it does (CONTRACT "Algorithms"):

* New order      -> cheapest feasible insertion over the live fleet, emits the
                    winning van's plan with decision "assign" and an explanation
                    comparing it with the runner-up van.
* Delivered      -> drops the order, scores it on-time / late against promiseBy
                    (sim time), emits that van's plan.
* Traffic        -> jam/rain start or end triggers a re-plan (local search) and a
                    re-emit of every van with fresh ETAs; a breakdown relocates every
                    stop of the broken van.
* Risk           -> any unlocked stop with risk >= 70% triggers a local search
                    (hysteresis: at most one risk re-plan per RISK_REPLAN_GAP sim-s,
                    max one move per order per 5 sim-min).
* Periodic       -> every 30 sim-s a local search, then a full re-emit of all vans
                    (reason "periodic", decision null) so late joiners and gen stay
                    in sync.
* Naive shadow   -> `NaiveFleet`, a virtual fleet fed the same orders and traffic
                    (nearest van, FIFO, never re-sequences, plans as if roads were
                    free but is slowed by real traffic when it drives). Each plan
                    carries `naiveStops` of the naive van with the same index.
* kpi.compare    -> every 5 s wall: both arms' on-time %, km, breaches avoided,
                    events/s and p50 pipeline latency (first trace hop -> dispatcher).

Restart resilience: with RESYNC_ON_START=true the dispatcher reads orders.raw and
dispatch.plan from the beginning (fresh consumer group) on start, restores the last
published assignment of every still-open order and re-inserts the rest. This is
best effort: orders whose delivery event fell outside topic retention may linger
until their promise is more than STALE_ORDER_MIN in the past.

Delivery timing: an order is on time if its delivery *completed* (gen emits the
delivered event after the dwell, stamped with that sim time) by promiseBy. gen's
own `onTime`/`lateMin` fields win when present, so dispatcher, slaguard and gen
always agree; the naive shadow scores at the end of its dwell the same way.
See `delivery_late_min`.
"""
from __future__ import annotations

import collections
import logging
import math
import re
import time
from dataclasses import dataclass, field
from typing import Callable, Optional

from lib.config import Config
from lib.eta import StopEta, eta_walk, stop_promise_ms, stop_service_min
from lib.geo import haversine_km, move_toward
from lib.insertion import (CAPACITY_ITEMS, VanPlan, cheapest_insertion, remove_stop,
                           route_cost, stop_items)
from lib.localsearch import improve
from lib.sim import MIN_MS, SimClock, iso_utc, parse_iso_ms, wall_ms
from lib.trace import carry
from lib.travel import (ROAD_FACTOR, TrafficEvent, TrafficState, crow_speed_kmh,
                        route_road_km)
from lib.zones import HUB_ID, HUB_LAT, HUB_LON, zone_label, zone_of

log = logging.getLogger("dabba.dispatcher")

STAGE = "dispatcher"
RISK_TRIGGER = 0.70            # any stop at/above this risk triggers a re-plan
RISK_REPLAN_GAP_MS = 20_000    # sim ms between risk-triggered re-plans (hysteresis)
PERIODIC_MS = 30_000           # sim ms between full re-emits
KPI_EVERY_MS = 5_000           # wall ms between kpi.compare messages
MOVE_COOLDOWN_MS = 5 * MIN_MS  # one move per order per 5 sim-min
LOCK_NEAR_KM = 0.5             # first stop is locked once the van is this close
DEFAULT_PROMISE_MIN = 60.0
TRAFFIC_SEARCH_DELAY_MS = 1_500  # wall ms between "fresh ETAs" and the re-plan
STARTUP_HOLD_MS = 3_000        # wall ms to hold orders until every van has reported
STALE_ORDER_MIN = 120.0        # resync ignores orders this far past their promise
MAX_OUTCOMES = 5000            # bounded memory for per-order outcome maps
NAIVE_STEP_MS = 10_000         # naive shadow integrates in <= 10 sim-s steps
MAX_NAIVE_GAP_MS = 10 * MIN_MS  # never integrate more than this in one tick
JUMP_KM = 3.0                  # ignore GPS jumps larger than this for km KPIs
RESYNC_TIMEOUT_S = 15.0
RESYNC_IDLE_S = 2.0
BREAKDOWN_MOVE_MARGIN_MIN = 0.5  # relocate a broken van's stop only if it saves this much cost


# --------------------------------------------------------------------------
# Small helpers shared with apps/slaguard.py
# --------------------------------------------------------------------------
def van_ids(count: int) -> list[str]:
    """Fleet ids as gen uses them: VAN-01 .. VAN-NN."""
    return [f"VAN-{i:02d}" for i in range(1, max(1, int(count)) + 1)]


def finite(value, default: Optional[float] = None) -> Optional[float]:
    try:
        f = float(value)
    except (TypeError, ValueError):
        return default
    return f if math.isfinite(f) else default


def valid_latlon(lat, lon) -> Optional[tuple[float, float]]:
    la, lo = finite(lat), finite(lon)
    if la is None or lo is None or not (-90 <= la <= 90 and -180 <= lo <= 180):
        return None
    return la, lo


def delivery_late_min(msg: dict, promise_ms: Optional[int],
                      fallback_ms: Optional[int] = None) -> Optional[float]:
    """Minutes late (0.0 = on time) for a `delivered` event, None if unknown.

    gen's `onTime` / `lateMin` win; otherwise the event's simTs (delivery
    completion) is compared with promiseBy."""
    if isinstance(msg.get("onTime"), bool):
        if msg["onTime"]:
            return 0.0
        late = finite(msg.get("lateMin"))
        if late is not None and late > 0:
            return late
    if promise_ms is None:
        promise_ms = parse_iso_ms(msg.get("promiseBy"))
    done = parse_iso_ms(msg.get("simTs"))
    done = fallback_ms if done is None else done
    if promise_ms is None or done is None:
        return None
    return max(0.0, (done - promise_ms) / MIN_MS)


def short_label(label: str) -> str:
    """'Silk Board junction' -> 'Silk Board'; 'Agara junction (ORR x ...)' -> 'Agara'."""
    s = re.sub(r"\s*\(.*?\)", "", str(label or "")).split(",")[0].strip()
    s = re.sub(r"\s+(junction|signal|flyover|stretch)\b.*$", "", s, flags=re.I).strip()
    return s or str(label or "traffic")


def event_phrase(ev: TrafficEvent) -> str:
    """Human cause text, e.g. 'Silk Board jam (×0.3)' or 'city-wide rain (×0.7)'."""
    f = f"×{round(ev.speed_factor, 2):g}"
    if ev.kind == "rain":
        return f"city-wide rain ({f})"
    return f"{short_label(ev.label or zone_label(ev.zone_id))} jam ({f})"


def route_causes(lat: float, lon: float, stops: list, upto: int, now_ms: int,
                 traffic: Optional[TrafficState]) -> list[TrafficEvent]:
    """Active area events touched by the route start -> stops[0..upto] (inclusive)."""
    if traffic is None:
        return []
    events = traffic.area_events(now_ms)
    if not events:
        return []
    hit: dict[str, TrafficEvent] = {}
    plat, plon = lat, lon
    for stop in stops[:max(0, upto) + 1]:
        p = valid_latlon(stop.get("lat"), stop.get("lon"))
        if p is None:
            continue
        for ev in events:
            if ev.event_id not in hit and ev.touches_segment(plat, plon, p[0], p[1]):
                hit[ev.event_id] = ev
        plat, plon = p
    # strongest slowdown first
    return sorted(hit.values(), key=lambda e: e.speed_factor)


def causes_text(events: list[TrafficEvent]) -> str:
    return " + ".join(event_phrase(e) for e in events[:2])


def fmt_min(x: Optional[float]) -> str:
    return "?" if x is None else f"{x:.1f}".rstrip("0").rstrip(".")


def fmt_signed(x: float) -> str:
    return ("+" if x >= -0.05 else "−") + fmt_min(abs(x) if abs(x) >= 0.05 else 0.0)


def parse_order(msg: dict, now_ms: int) -> Optional[dict]:
    """orders.raw `order` message -> planner stop dict, or None if invalid."""
    oid = msg.get("orderId")
    if not isinstance(oid, str) or not oid.strip():
        return None
    drop = msg.get("drop") if isinstance(msg.get("drop"), dict) else {}
    p = valid_latlon(drop.get("lat"), drop.get("lon"))
    if p is None:
        return None
    created = parse_iso_ms(msg.get("simTs"))
    created = now_ms if created is None else created
    promise = parse_iso_ms(msg.get("promiseBy"))
    if promise is None:
        promise = int(created + DEFAULT_PROMISE_MIN * MIN_MS)
    items = finite(msg.get("items"), 1.0)
    items = int(max(1, min(CAPACITY_ITEMS, round(items))))
    service = finite(msg.get("serviceMin"), 3.0)
    service = 3.0 if service < 0 or service > 60 else service
    prio = str(msg.get("priority") or "standard").lower()
    prio = prio if prio in ("express", "standard") else "standard"
    area = drop.get("area") or zone_label(zone_of(p[0], p[1]))
    return {"orderId": oid.strip(), "lat": p[0], "lon": p[1], "promise_ms": int(promise),
            "serviceMin": service, "items": items, "priority": prio, "area": str(area),
            "created_ms": int(created)}


# --------------------------------------------------------------------------
# Live fleet model
# --------------------------------------------------------------------------
@dataclass
class Van:
    van_id: str
    index: int
    lat: float = HUB_LAT
    lon: float = HUB_LON
    status: str = "idle"
    speed_kmh: float = 0.0
    next_order: Optional[str] = None
    stops: list = field(default_factory=list)   # orderIds in visiting order
    plan_version: int = 0
    at_stop_since: Optional[int] = None         # sim ms
    last_trace_msg: Optional[dict] = None       # latest fleet.state (trace source)
    seen: bool = False


# --------------------------------------------------------------------------
# Naive shadow fleet
# --------------------------------------------------------------------------
@dataclass
class NaiveVan:
    van_id: str
    lat: float = HUB_LAT
    lon: float = HUB_LON
    queue: list = field(default_factory=list)   # stop dicts, FIFO
    serving: bool = False                       # dwelling at queue[0]
    dwell_until: int = 0
    km: float = 0.0
    placed: bool = False                        # start position copied from the real van


class NaiveFleet:
    """A dispatcher without Dabba: nearest van by current position, FIFO append,
    never re-sequences or re-assigns. It plans as if roads were free, but its
    vans are moved with the real travel model, so traffic still slows them."""

    def __init__(self, ids: list[str]) -> None:
        self.vans = [NaiveVan(v) for v in ids]
        self.by_id = {v.van_id: v for v in self.vans}
        self.sim_ms: Optional[int] = None
        self.delivered = 0
        self.late = 0
        self.outcome: "collections.OrderedDict[str, bool]" = collections.OrderedDict()
        self.known: set[str] = set()

    @property
    def km(self) -> float:
        return sum(v.km for v in self.vans)

    def active_orders(self) -> int:
        return sum(len(v.queue) for v in self.vans)

    def assign(self, stop: dict, traffic: Optional[TrafficState], now_ms: int) -> Optional[str]:
        oid = stop["orderId"]
        if oid in self.known:
            return None
        self.known.add(oid)

        def ok(v: NaiveVan) -> bool:
            broken = traffic is not None and traffic.breakdown_until(v.van_id, now_ms)
            load = sum(stop_items(s) for s in v.queue)
            return not broken and load + stop_items(stop) <= CAPACITY_ITEMS

        pool = [v for v in self.vans if ok(v)] or self.vans
        # nearest by current position; exact ties (e.g. vans parked together at the
        # hub) go to the shorter queue instead of always the first van
        best = min(pool, key=lambda v: (round(haversine_km(v.lat, v.lon, stop["lat"], stop["lon"]), 3),
                                        len(v.queue)))
        best.queue.append(dict(stop))
        return best.van_id

    def place(self, van_id: str, lat: float, lon: float) -> None:
        """Start a shadow van where the real van first reported (same fleet, same
        starting line); later positions come from the shadow's own simulation."""
        v = self.by_id.get(van_id)
        if v is not None and not v.placed:
            v.lat, v.lon, v.placed = lat, lon, True

    def drop(self, order_id: str) -> None:
        """Remove an order that the real system cancelled/forgot (rare)."""
        for v in self.vans:
            v.queue, _ = remove_stop(v.queue, order_id)

    def step(self, now_ms: int, traffic: Optional[TrafficState]) -> None:
        """Advance the shadow fleet to sim time `now_ms`."""
        if self.sim_ms is None:
            self.sim_ms = now_ms
            return
        if now_ms < self.sim_ms - MIN_MS:
            self.sim_ms = now_ms  # sim clock jumped back (e.g. demo loop restart)
            return
        if now_ms <= self.sim_ms:
            return
        t = max(self.sim_ms, now_ms - MAX_NAIVE_GAP_MS)
        while t < now_ms:
            dt = min(NAIVE_STEP_MS, now_ms - t)
            for v in self.vans:
                self._advance(v, t, dt, traffic)
            t += dt
        self.sim_ms = now_ms

    def _advance(self, v: NaiveVan, t: int, dt: int, traffic: Optional[TrafficState]) -> None:
        end = t + dt
        if traffic is not None:
            until = traffic.breakdown_until(v.van_id, t)
            if until:
                t = min(end, until)
        while t < end and v.queue:
            if v.serving:  # dwelling at queue[0]
                if v.dwell_until > end:
                    return
                t = max(t, v.dwell_until)
                done = v.queue.pop(0)
                v.serving = False
                self._score(done["orderId"], t, done.get("promise_ms"))
                continue
            stop = v.queue[0]
            speed = max(0.1, crow_speed_kmh(v.lat, v.lon, t, traffic))
            step_km = speed * (end - t) / 3_600_000.0
            dist = haversine_km(v.lat, v.lon, stop["lat"], stop["lon"])
            if dist <= step_km:
                used = int(dist / speed * 3_600_000.0)
                t += used
                v.km += dist * ROAD_FACTOR
                v.lat, v.lon = stop["lat"], stop["lon"]
                v.serving = True
                v.dwell_until = int(t + stop_service_min(stop) * MIN_MS)
            else:
                nlat, nlon, _ = move_toward(v.lat, v.lon, stop["lat"], stop["lon"], step_km)
                v.km += step_km * ROAD_FACTOR
                v.lat, v.lon = nlat, nlon
                t = end

    def _score(self, oid: str, done_ms: int, promise_ms: Optional[int]) -> None:
        late = promise_ms is not None and done_ms > promise_ms
        self.delivered += 1
        self.late += int(late)
        self.outcome[oid] = not late
        while len(self.outcome) > MAX_OUTCOMES:
            self.outcome.popitem(last=False)

    def predicted_late(self, now_ms: int, traffic: Optional[TrafficState]) -> set[str]:
        """Open naive orders whose (traffic-aware) ETA is past their promise."""
        out: set[str] = set()
        for v in self.vans:
            if not v.queue:
                continue
            delay = max(0.0, (v.dwell_until - now_ms) / MIN_MS)
            if traffic is not None:
                until = traffic.breakdown_until(v.van_id, now_ms)
                if until:
                    delay = max(delay, (until - now_ms) / MIN_MS)
            pending = v.queue[1:] if v.serving else v.queue
            for e in eta_walk(v.lat, v.lon, pending, now_ms, traffic, delay):
                if e.slack_min is not None and e.slack_min < 0:
                    out.add(e.order_id)
        return out

    def stops_of(self, index: int) -> list[dict]:
        if not 0 <= index < len(self.vans):
            return []
        v = self.vans[index]
        return [{"orderId": s["orderId"], "lat": s["lat"], "lon": s["lon"]} for s in v.queue]

    def position_of(self, index: int) -> Optional[dict]:
        if not 0 <= index < len(self.vans):
            return None
        v = self.vans[index]
        return {"lat": round(v.lat, 6), "lon": round(v.lon, 6)}


# --------------------------------------------------------------------------
# Dispatcher app
# --------------------------------------------------------------------------
class DispatcherApp:
    def __init__(self, cfg: Config, clock: Optional[SimClock] = None,
                 wall_fn: Callable[[], int] = wall_ms, resync: bool = False,
                 out_plan: str = "dispatch.plan", out_kpi: str = "kpi.compare") -> None:
        self.cfg = cfg
        self.clock = clock or SimClock(cfg.sim_speed)
        self.wall = wall_fn
        self.resync = resync
        self.out_plan = out_plan
        self.out_kpi = out_kpi
        self.bus = None
        self.traffic = TrafficState()
        ids = van_ids(cfg.van_count)
        self.vans: dict[str, Van] = {v: Van(v, i) for i, v in enumerate(ids)}
        self.naive = NaiveFleet(ids)
        self.orders: dict[str, dict] = {}           # open orders (stop dicts)
        self.unassigned: list[str] = []              # open orders no van could take yet
        self.done: "collections.OrderedDict[str, bool]" = collections.OrderedDict()
        self.delivered = 0
        self.late = 0
        self.dabba_km = 0.0
        self.last_move: dict[str, int] = {}          # orderId -> sim ms of last move
        self.order_trace: dict[str, dict] = {}       # orderId -> order msg (trace source)
        self.pending_traffic: Optional[dict] = None  # traffic msg awaiting re-plan
        self.traffic_search: Optional[dict] = None   # phase 2 of a traffic re-plan
        self.last_risk_replan = -10**15
        self.last_periodic: Optional[int] = None
        self.last_kpi_wall = 0
        self.events = 0
        self.events_window_start = wall_fn()
        self.events_per_sec = 0.0
        self.latencies: collections.deque = collections.deque(maxlen=500)
        self.avoided: list[str] = []
        # Orders that arrive before the fleet has reported (gen's warm start lands
        # before the first fleet.state) are held briefly, so both arms plan from
        # real van positions instead of everyone "at the hub".
        self.held: list[dict] = []
        self.started_wall = wall_fn()

    # ---- lifecycle --------------------------------------------------------
    def attach(self, bus) -> None:
        self.bus = bus

    def on_start(self, now_ms: int) -> None:
        if self.resync and self.bus is not None:
            try:
                self._resync()
            except Exception:
                log.exception("resync failed; starting with an empty book")

    # ---- time -------------------------------------------------------------
    def now(self) -> int:
        return self.clock.now_ms()

    def _observe(self, msg: dict) -> None:
        if msg.get("simTs") is not None:
            self.clock.observe(msg.get("simTs"))

    # ---- input ------------------------------------------------------------
    def on_message(self, topic: str, msg: dict) -> None:
        self.events += 1
        self._observe(msg)
        self._sample_latency(msg)
        if topic == "orders.raw":
            kind = str(msg.get("type") or "order").lower()
            if kind == "delivered":
                self.on_delivered(msg)
            elif kind == "order":
                self.on_order(msg)
        elif topic == "traffic.raw":
            self.on_traffic(msg)
        elif topic == "fleet.state":
            self.on_fleet(msg)

    def _sample_latency(self, msg: dict) -> None:
        trace = msg.get("trace")
        if not isinstance(trace, list) or not trace:
            return
        first = next((h for h in trace if isinstance(h, dict) and h.get("stage") == "gen"),
                     trace[0])
        ts = finite(first.get("ts_ms") if isinstance(first, dict) else None)
        if ts is not None:
            lat = self.wall() - ts
            if 0 <= lat < 120_000:  # ignore replays / clock skew
                self.latencies.append(lat)

    def _van(self, van_id) -> Optional[Van]:
        if not isinstance(van_id, str) or not van_id.strip():
            return None
        van_id = van_id.strip()
        v = self.vans.get(van_id)
        if v is None and len(self.vans) < 64:  # accept vans beyond VAN_COUNT (bounded)
            v = Van(van_id, len(self.vans))
            self.vans[van_id] = v
            self.naive.vans.append(NaiveVan(van_id))
            self.naive.by_id[van_id] = self.naive.vans[-1]
        return v

    def on_fleet(self, msg: dict) -> None:
        v = self._van(msg.get("vanId"))
        p = valid_latlon(msg.get("lat"), msg.get("lon"))
        if v is None or p is None:
            return
        if v.seen:
            d = haversine_km(v.lat, v.lon, p[0], p[1])
            if d < JUMP_KM:
                self.dabba_km += d * ROAD_FACTOR
        v.lat, v.lon, v.seen = p[0], p[1], True
        self.naive.place(v.van_id, p[0], p[1])
        status = str(msg.get("status") or "driving")
        if status == "at_stop" and v.status != "at_stop":
            v.at_stop_since = parse_iso_ms(msg.get("simTs")) or self.now()
        elif status != "at_stop":
            v.at_stop_since = None
        v.status = status
        v.speed_kmh = finite(msg.get("speedKmh"), 0.0)
        v.next_order = msg.get("nextOrderId") if isinstance(msg.get("nextOrderId"), str) else None
        v.last_trace_msg = {"trace": msg.get("trace")}

    def _fleet_ready(self) -> bool:
        return all(v.seen for v in self.vans.values()) or             self.wall() - self.started_wall >= STARTUP_HOLD_MS

    def release_held(self) -> None:
        if self.held and self._fleet_ready():
            held, self.held = self.held, []
            for m in held:
                self.on_order(m)

    def on_order(self, msg: dict) -> None:
        if not self._fleet_ready():
            if len(self.held) < 500:
                self.held.append(msg)
            return
        now = self.now()
        stop = parse_order(msg, now)
        if stop is None:
            log.warning("skipping invalid order message %s", msg.get("orderId"))
            return
        oid = stop["orderId"]
        if oid in self.orders or oid in self.done:
            return  # duplicate / replay
        self.orders[oid] = stop
        self.order_trace[oid] = {"trace": msg.get("trace")}
        self.naive.step(now, self.traffic)
        self.naive.assign(stop, self.traffic, now)
        if not self._assign(oid, now, msg):
            self.unassigned.append(oid)
            log.warning("no feasible van for %s yet; will retry", oid)

    def on_delivered(self, msg: dict) -> None:
        oid = msg.get("orderId")
        if not isinstance(oid, str) or oid in self.done:
            return
        stop = self.orders.pop(oid, None)
        late_min = delivery_late_min(msg, stop_promise_ms(stop) if stop else None, self.now())
        if stop is not None or late_min is not None:
            late = late_min is not None and late_min > 0
            self.delivered += 1
            self.late += int(late)
            self.done[oid] = not late
            while len(self.done) > MAX_OUTCOMES:
                self.done.popitem(last=False)
        self.order_trace.pop(oid, None)
        self.last_move.pop(oid, None)
        if oid in self.unassigned:
            self.unassigned.remove(oid)
        owner = None
        for v in self.vans.values():
            if oid in v.stops:
                v.stops.remove(oid)
                owner = v
        if owner is None:
            owner = self.vans.get(msg.get("vanId")) if isinstance(msg.get("vanId"), str) else None
        if owner is not None:
            owner.at_stop_since = None
            self.emit_plan(owner.van_id, "delivered", None, msg)

    def on_traffic(self, msg: dict) -> None:
        now = self.now()
        kind = str(msg.get("kind") or "").lower()
        ev = self.traffic.apply(msg, now)
        if ev is None:
            return
        self.naive.step(now, self.traffic)
        if kind == "breakdown" and ev.van_id:
            self._van(ev.van_id)
            self.relocate_broken(ev, msg)
        elif ev.affects_area or kind == "clear":
            # jam / rain start or end: re-plan on the next tick (coalesces bursts)
            self.pending_traffic = {"msg": msg, "event": ev, "ended": kind == "clear"}

    # ---- planner views ----------------------------------------------------
    def _stops(self, v: Van) -> list[dict]:
        return [self.orders[o] for o in v.stops if o in self.orders]

    def plan_view(self, v: Van, now: int) -> VanPlan:
        stops = self._stops(v)
        broken = self.traffic.breakdown_until(v.van_id, now)
        down = bool(broken) or v.status == "breakdown"
        locked, busy = 0, 0
        if stops:
            first = stops[0]
            near = haversine_km(v.lat, v.lon, first["lat"], first["lon"]) <= LOCK_NEAR_KM
            if v.status == "at_stop" and (v.next_order in (None, first["orderId"])):
                locked = 1
                since = v.at_stop_since or now
                busy = int(since + stop_service_min(first) * MIN_MS)
            elif near:
                locked = 1
        if broken:
            busy = max(busy, broken)
        return VanPlan(v.van_id, v.lat, v.lon, stops, available=not down,
                       locked=locked, busy_until_ms=busy)

    def fleet_view(self, now: int) -> list[VanPlan]:
        return [self.plan_view(v, now) for v in self.vans.values()]

    def _set_stops(self, van_id: str, stops: list[dict]) -> None:
        self.vans[van_id].stops = [s["orderId"] for s in stops]

    # ---- assignment -------------------------------------------------------
    def _assign(self, oid: str, now: int, src_msg: Optional[dict]) -> bool:
        stop = self.orders[oid]
        fleet = self.fleet_view(now)
        base = {vp.van_id: route_cost(vp, None, now, self.traffic) for vp in fleet}
        ids = [vp.van_id for vp in fleet]
        per_van = []
        for vid in ids:  # best insertion per van (same imbalance baseline for all)
            ins = cheapest_insertion(stop, fleet, now, self.traffic,
                                     exclude=[x for x in ids if x != vid], base_costs=base)
            if ins is not None:
                per_van.append(ins)
        if not per_van:
            return False
        per_van.sort(key=lambda i: i.delta_cost)
        best = per_van[0]
        runner = per_van[1] if len(per_van) > 1 else None
        self._set_stops(best.van_id, best.new_stops)
        decision = {"action": "assign", "orderId": oid, "fromVan": None, "toVan": best.van_id,
                    "deltaMin": round(best.detour_min, 1),
                    "riskBefore": runner.eta.risk_pct if runner else None,
                    "riskAfter": best.eta.risk_pct,
                    "explain": self._explain_assign(stop, best, runner, fleet, now)}
        self.emit_plan(best.van_id, "new_order", decision, src_msg or self.order_trace.get(oid))
        return True

    def _explain_assign(self, stop, best, runner, fleet, now) -> str:
        e = best.eta
        tag = f"{stop['orderId']} ({stop.get('area', '?')}"
        tag += ", express)" if stop.get("priority") == "express" else ")"
        slack = "" if e.slack_min is None else (
            f", {fmt_min(e.slack_min)} min slack" if e.slack_min >= 0
            else f", {fmt_min(-e.slack_min)} min late")
        text = (f"Assigned {tag} to {best.van_id}: detour {fmt_signed(best.detour_min)} min, "
                f"stop #{best.position + 1}{slack}, {e.risk_pct}% risk")
        if runner is not None:
            rv = next((vp for vp in fleet if vp.van_id == runner.van_id), None)
            why = ""
            if rv is not None:
                causes = route_causes(rv.lat, rv.lon, runner.new_stops, runner.position,
                                      now, self.traffic)
                if causes:
                    why = f" via {causes_text(causes)}"
                elif not rv.available:
                    why = " (broken down)"
            text += (f". Next best {runner.van_id}: detour {fmt_signed(runner.detour_min)} min, "
                     f"{runner.eta.risk_pct}% risk{why}")
        else:
            text += ". Only feasible van"
        return text

    def retry_unassigned(self, now: int) -> None:
        for oid in list(self.unassigned):
            if oid not in self.orders:
                self.unassigned.remove(oid)
            elif self._assign(oid, now, None):
                self.unassigned.remove(oid)

    # ---- breakdown --------------------------------------------------------
    def relocate_broken(self, ev: TrafficEvent, msg: dict) -> None:
        now = self.now()
        van = self.vans.get(ev.van_id)
        if van is None:
            return
        mins = max(0.0, (ev.until_ms - now) / MIN_MS)
        moved, stuck = [], []
        for oid in list(van.stops):
            stop = self.orders.get(oid)
            if stop is None:
                van.stops.remove(oid)
                continue
            fleet = [vp for vp in self.fleet_view(now) if vp.van_id != van.van_id]
            before = eta_walk(van.lat, van.lon, self._stops(van), now, self.traffic, mins)
            risk_before = next((e for e in before if e.order_id == oid), None)
            ins = cheapest_insertion(stop, fleet, now, self.traffic)
            if ins is None:
                stuck.append(oid)
                continue
            # Waiting out a short breakdown can beat a long detour on another van:
            # move only if the receiving van does better than the broken van would
            # once it is back on the road (same cost function as everywhere else).
            bv = self.plan_view(van, now)
            keep_cost = (route_cost(bv, None, now, self.traffic).total
                         - route_cost(bv, remove_stop(bv.stops, oid)[0], now, self.traffic).total)
            if ins.delta_cost >= keep_cost - BREAKDOWN_MOVE_MARGIN_MIN:
                stuck.append(oid)
                continue
            van.stops.remove(oid)
            self._set_stops(ins.van_id, ins.new_stops)
            self.last_move[oid] = now
            e = ins.eta
            eta_delta = (None if risk_before is None
                         else round((e.eta_ms - risk_before.eta_ms) / MIN_MS, 1))
            explain = (f"Moved {oid} ({stop.get('area', '?')}) {van.van_id}→{ins.van_id}: "
                       f"{van.van_id} broke down ({fmt_min(mins)} min); {ins.van_id} detour "
                       f"{fmt_signed(ins.detour_min)} min")
            if eta_delta is not None and eta_delta <= -0.5:
                explain += f", arrives {fmt_min(-eta_delta)} min sooner"
            if e.slack_min is not None:
                explain += (f", keeps {fmt_min(e.slack_min)} min slack" if e.slack_min >= 0
                            else f", {fmt_min(-e.slack_min)} min late (best available)")
            decision = {"action": "move", "orderId": oid, "fromVan": van.van_id,
                        "toVan": ins.van_id, "deltaMin": eta_delta,
                        "costDeltaMin": round(ins.delta_cost, 1),
                        "riskBefore": risk_before.risk_pct if risk_before else None,
                        "riskAfter": e.risk_pct, "explain": explain}
            moved.append(oid)
            self.emit_plan(ins.van_id, "breakdown", decision, msg)
        log.info("%s broke down for %.0f min: moved %d stop(s), kept %d",
                 van.van_id, mins, len(moved), len(stuck))
        # the broken van's own plan carries no decision: each move is on the receiver
        self.emit_plan(van.van_id, "breakdown", None, msg)

    # ---- re-planning ------------------------------------------------------
    def _can_move(self, oid: str, from_van: str) -> bool:
        last = self.last_move.get(oid)
        return last is None or self.now() - last >= MOVE_COOLDOWN_MS

    def replan(self, now: int, reason_hint: str, src_msg: Optional[dict] = None,
               emit_all: bool = False) -> list[dict]:
        """Local search over the live fleet. Emits plans for changed vans (or all
        vans when `emit_all`). Returns the move decisions applied."""
        fleet = self.fleet_view(now)
        before_ids = {vp.van_id: [s["orderId"] for s in vp.stops] for vp in fleet}
        res = improve(fleet, now, self.traffic, can_move=self._can_move)
        # vanId -> every decision touching it (moves first, then resequences). Each
        # decision goes out as its own dispatch.plan, so two orders moved onto the
        # same van in one search show up as two decisions downstream.
        changed: dict[str, list[dict]] = {}
        if res.improved:
            by_id = {vp.van_id: vp for vp in fleet}
            for vp in res.vans:
                if [s["orderId"] for s in vp.stops] != before_ids.get(vp.van_id):
                    self._set_stops(vp.van_id, vp.stops)
            for mv in res.moves:
                mv = dict(mv)
                mv["explain"] = self._explain_move(mv, by_id, res, now)
                self.last_move[mv["orderId"]] = now
                for vid in dict.fromkeys((mv.get("fromVan"), mv.get("toVan"))):
                    if vid:
                        changed.setdefault(vid, []).append(mv)
            for decs in changed.values():
                decs.sort(key=lambda d: d["action"] != "move")  # stable: moves first
            log.info("replan (%s): %d move(s), cost %.1f -> %.1f in %.0f ms", reason_hint,
                     len(res.moves), res.cost_before, res.cost_after, res.elapsed_ms)
        targets = list(self.vans) if emit_all else list(changed)
        for vid in targets:
            src = src_msg or self.vans[vid].last_trace_msg
            for mv in changed.get(vid) or [None]:
                if reason_hint == "traffic":
                    reason = "traffic"
                elif mv is None:
                    reason = "periodic" if reason_hint == "periodic" else "resequence"
                else:
                    reason = "reassign" if mv["action"] == "move" else "resequence"
                self.emit_plan(vid, reason, mv, src)
        return res.moves

    def _explain_move(self, mv: dict, before: dict, res, now: int) -> str:
        """Plain-English reason for a local-search move, naming the traffic cause."""
        oid = mv["orderId"]
        stop = self.orders.get(oid, {})
        area = stop.get("area", "?")
        src = before.get(mv["fromVan"])
        dst_after = next((v for v in res.vans if v.van_id == mv["toVan"]), None)
        cause, delay = "", None
        if src is not None:
            idx = next((i for i, s in enumerate(src.stops) if s["orderId"] == oid), None)
            if idx is not None:
                events = route_causes(src.lat, src.lon, src.stops, idx, now, self.traffic)
                cause = causes_text(events)
                if events:
                    delay_min = src.start_delay_min(now)
                    with_t = eta_walk(src.lat, src.lon, src.stops, now, self.traffic, delay_min)
                    free = eta_walk(src.lat, src.lon, src.stops, now, None, delay_min)
                    delay = (with_t[idx].eta_ms - free[idx].eta_ms) / MIN_MS
        risk = f"risk {mv.get('riskBefore')}%→{mv.get('riskAfter')}%"
        d_eta = mv.get("deltaMin")
        if d_eta is None:
            eta_txt = ""
        elif d_eta <= -0.05:
            eta_txt = f", arrives {fmt_min(-d_eta)} min sooner"
        elif d_eta >= 0.05:
            eta_txt = (f", arrives {fmt_min(d_eta)} min later but frees {mv['fromVan']}"
                       if mv["action"] == "move" else
                       f", arrives {fmt_min(d_eta)} min later so other stops gain")
        else:
            eta_txt = ", same arrival"
        if mv["action"] == "move":
            head = f"Moved {oid} ({area}) {mv['fromVan']}→{mv['toVan']}: "
            if cause:
                head += f"{cause} adds {fmt_min(delay)} min" if delay and delay >= 0.5 \
                    else f"{cause} on {mv['fromVan']}'s route"
            else:
                head += f"{mv['fromVan']} running late"
            tail = ""
            if dst_after is not None:
                old_dst = before.get(mv["toVan"])
                c_new = route_cost(dst_after, None, now, self.traffic)
                c_old = route_cost(old_dst, None, now, self.traffic) if old_dst else None
                detour = c_new.route_min - (c_old.route_min if c_old else 0.0)
                e = next((x for x in c_new.etas if x.order_id == oid), None)
                tail = f"; {mv['toVan']} detour {fmt_signed(detour)} min"
                if e is not None and e.slack_min is not None and e.slack_min >= 0:
                    tail += f", keeps {fmt_min(e.slack_min)} min slack"
            return f"{head}{tail} ({risk}{eta_txt})"
        # resequence
        why = f" to dodge {cause}" if cause else ""
        verb = "brought forward" if d_eta is not None and d_eta < 0 else "reordered"
        return f"Resequenced {mv['fromVan']}: {oid} ({area}) {verb}{why} ({risk}{eta_txt})"

    # ---- output -----------------------------------------------------------
    def build_plan(self, van_id: str, reason: str, decision: Optional[dict],
                   src_msg: Optional[dict], now: Optional[int] = None) -> dict:
        now = self.now() if now is None else now
        v = self.vans[van_id]
        vp = self.plan_view(v, now)
        etas = eta_walk(vp.lat, vp.lon, vp.stops, now, self.traffic, vp.start_delay_min(now))
        stops = []
        for s, e in zip(vp.stops, etas):
            d = e.to_dict()
            d.update({"lat": round(s["lat"], 6), "lon": round(s["lon"], 6),
                      "area": s.get("area"), "promiseBy": iso_utc(s["promise_ms"]),
                      "priority": s.get("priority", "standard"),
                      "items": stop_items(s), "serviceMin": stop_service_min(s)})
            stops.append(d)
        v.plan_version += 1
        msg = {"v": 1, "vanId": van_id, "ts": iso_utc(self.wall()), "simTs": iso_utc(now),
               "planVersion": v.plan_version, "reason": reason, "stops": stops,
               "routeKm": round(route_road_km((vp.lat, vp.lon),
                                              [(s["lat"], s["lon"]) for s in vp.stops]), 2),
               "naiveStops": self.naive.stops_of(v.index),
               "naivePos": self.naive.position_of(v.index),
               "available": vp.available,
               "decision": decision}
        return carry(src_msg, msg, STAGE, self.wall())

    def emit_plan(self, van_id: str, reason: str, decision: Optional[dict],
                  src_msg: Optional[dict]) -> None:
        if self.bus is None or van_id not in self.vans:
            return
        self.bus.publish(self.out_plan, van_id, self.build_plan(van_id, reason, decision, src_msg))

    def build_kpi(self, now: int) -> dict:
        etas: list[StopEta] = []
        for vp in self.fleet_view(now):
            etas.extend(eta_walk(vp.lat, vp.lon, vp.stops, now, self.traffic,
                                 vp.start_delay_min(now)))
        slacks = [e.slack_min for e in etas if e.slack_min is not None]
        # open orders whose traffic-aware ETA is already past the promise (both arms
        # use the same eta_walk), so the dashboard can show "late + at risk" honestly
        # before the late deliveries themselves materialise
        dabba_pred = sum(1 for e in etas if e.slack_min is not None and e.slack_min < 0)
        dabba_pred += sum(1 for o in self.unassigned if o in self.orders)  # no van yet: count as at risk
        naive_pred = self.naive.predicted_late(now, self.traffic)
        avoided = [oid for oid, on_time in self.done.items() if on_time and (
            self.naive.outcome.get(oid) is False or oid in naive_pred)]
        self.avoided = avoided

        def pct(delivered, late):
            return round(100.0 * (delivered - late) / delivered, 1) if delivered else 100.0

        lat = sorted(self.latencies)
        return {
            "v": 1, "ts": iso_utc(self.wall()), "simTs": iso_utc(now), "hubId": HUB_ID,
            "dabba": {"onTimePct": pct(self.delivered, self.late), "delivered": self.delivered,
                      "late": self.late, "activeOrders": len(self.orders),
                      "predictedLate": dabba_pred,
                      "avgSlackMin": round(sum(slacks) / len(slacks), 1) if slacks else None,
                      "km": round(self.dabba_km, 1)},
            "naive": {"onTimePct": pct(self.naive.delivered, self.naive.late),
                      "delivered": self.naive.delivered, "late": self.naive.late,
                      "activeOrders": self.naive.active_orders(),
                      "predictedLate": len(naive_pred), "km": round(self.naive.km, 1)},
            "breachesAvoided": len(avoided),
            "avoidedOrders": avoided[-20:],
            "eventsPerSec": round(self.events_per_sec, 1),
            "p50LatencyMs": int(lat[len(lat) // 2]) if lat else None,
            "caption": (f"Same orders · same traffic · same travel model · "
                        f"seed {self.cfg.seed}"),
            "trace": [{"stage": STAGE, "ts_ms": self.wall()}],
        }

    # ---- tick -------------------------------------------------------------
    def on_tick(self, now_ms: int) -> None:
        now = self.now()
        wall = self.wall()
        gone = self.traffic.expire(now)
        if any(ev.affects_area for ev in gone) and self.pending_traffic is None:
            self.pending_traffic = {"msg": None, "event": gone[0], "ended": True}
        self.naive.step(now, self.traffic)
        self.release_held()
        if self.unassigned:
            self.retry_unassigned(now)

        did_full = False
        if self.pending_traffic is not None:
            # Phase 1: re-emit every plan with traffic-aware ETAs, so slaguard and the
            # dashboard see what the disruption does to the current plan ...
            p, self.pending_traffic = self.pending_traffic, None
            for vid in list(self.vans):
                self.emit_plan(vid, "traffic", None, p.get("msg") or self.vans[vid].last_trace_msg)
            self.traffic_search = {"msg": p.get("msg"), "at": wall + TRAFFIC_SEARCH_DELAY_MS}
            self.last_risk_replan = now
            did_full = True
        elif self.traffic_search is not None and wall >= self.traffic_search["at"]:
            # ... phase 2: re-plan around it (only changed vans are re-emitted).
            q, self.traffic_search = self.traffic_search, None
            self.replan(now, "traffic_search", q.get("msg"))
            self.last_risk_replan = now
            did_full = True
        elif now - self.last_risk_replan >= RISK_REPLAN_GAP_MS and self._risk_high(now):
            self.last_risk_replan = now
            self.replan(now, "risk")

        if self.last_periodic is None:
            self.last_periodic = now
        elif now - self.last_periodic >= PERIODIC_MS:
            self.last_periodic = now
            if not did_full:
                self.replan(now, "periodic", emit_all=True)

        if wall - self.last_kpi_wall >= KPI_EVERY_MS:
            span = max(1, wall - self.events_window_start)
            self.events_per_sec = self.events * 1000.0 / span
            self.events, self.events_window_start = 0, wall
            self.last_kpi_wall = wall
            if self.bus is not None:
                self.bus.publish(self.out_kpi, HUB_ID, self.build_kpi(now))

    def _risk_high(self, now: int) -> bool:
        for vp in self.fleet_view(now):
            if not vp.stops:
                continue
            c = route_cost(vp, None, now, self.traffic)
            for i, e in enumerate(c.etas):
                if i >= vp.locked and e.risk >= RISK_TRIGGER and self._can_move(e.order_id, vp.van_id):
                    return True
        return False

    # ---- restart resilience -------------------------------------------------
    def _resync(self) -> None:
        """Rebuild open orders (and last assignments) from topic history."""
        group = self.cfg.group(f"dispatcher.resync.{self.wall()}")
        sub = self.bus.subscribe(["orders.raw", "dispatch.plan"], group, from_beginning=True)
        orders: dict[str, dict] = {}
        delivered: set[str] = set()
        plans: dict[str, list[str]] = {}
        start = time.monotonic()
        last_data = start
        n = 0
        try:
            while time.monotonic() - start < RESYNC_TIMEOUT_S:
                batch = sub.poll(500)
                if batch:
                    last_data = time.monotonic()
                elif n and time.monotonic() - last_data >= RESYNC_IDLE_S:
                    break
                for topic, msg in batch:
                    if not isinstance(msg, dict):
                        continue
                    n += 1
                    self._observe(msg)
                    if topic == "orders.raw":
                        oid = msg.get("orderId")
                        if str(msg.get("type") or "order").lower() == "delivered":
                            delivered.add(oid)
                        elif isinstance(oid, str):
                            orders[oid] = msg
                    elif topic == "dispatch.plan" and isinstance(msg.get("vanId"), str):
                        st = msg.get("stops") if isinstance(msg.get("stops"), list) else []
                        plans[msg["vanId"]] = [s.get("orderId") for s in st if isinstance(s, dict)]
        finally:
            try:
                sub.close()
            except Exception:
                pass
        now = self.now()
        restored = 0
        for oid, msg in orders.items():
            if oid in delivered:
                continue
            stop = parse_order(msg, now)
            if stop is None or now - stop["promise_ms"] > STALE_ORDER_MIN * MIN_MS:
                continue
            self.orders[oid] = stop
            self.naive.assign(stop, self.traffic, now)
        for vid, oids in plans.items():
            v = self._van(vid)
            if v is not None:
                v.stops = [o for o in oids if o in self.orders]
                restored += len(v.stops)
        placed = {o for v in self.vans.values() for o in v.stops}
        for oid in self.orders:
            if oid not in placed and not self._assign(oid, now, None):
                self.unassigned.append(oid)
        log.info("resync: read %d msgs, %d open orders (%d restored to their van)",
                 n, len(self.orders), restored)
        for vid in self.vans:
            self.emit_plan(vid, "periodic", None, None)


def build(cfg: Config):
    in_topics = cfg.topics_in(["orders.raw", "traffic.raw", "fleet.state"])
    out_topics = cfg.topics_out(["dispatch.plan", "kpi.compare"])
    out_plan = next((t for t in out_topics if t.endswith("dispatch.plan")), out_topics[0])
    out_kpi = next((t for t in out_topics if t.endswith("kpi.compare")),
                   out_topics[-1] if len(out_topics) > 1 else "kpi.compare")
    resync = cfg.get("RESYNC_ON_START", "false").lower() in ("1", "true", "yes", "on")
    app = DispatcherApp(cfg, resync=resync, out_plan=out_plan, out_kpi=out_kpi)
    return app, in_topics, out_topics, min(cfg.tick_ms, 1000)
