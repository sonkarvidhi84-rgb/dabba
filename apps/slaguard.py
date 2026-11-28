"""ROLE=slaguard: SLA-breach watchdog (Condense Custom Transform).

Consumes  fleet.state, dispatch.plan, traffic.raw, orders.raw
Produces  alerts.raw (key alertId)

Risk is recomputed independently of the dispatcher: for every van, the latest
plan's stops are walked from the van's *live* position (fleet.state) with the
shared travel model and the active traffic (lib.eta.eta_walk). Alerts use
hysteresis per order so a risk hovering around a threshold does not spam:

    none     -> warning   when risk >= 40%            (alert: sla_risk / warning)
    any      -> critical  when risk >= 70%            (alert: sla_risk / critical)
    critical -> warning   when risk <  60%            (silent)
    *        -> none      when risk <  30%            (silent, or breach_avoided /
                                                       info if the order was critical
                                                       and its plan changed since)

Other alerts: late_delivered (delivered after promiseBy), breakdown (traffic.raw
kind breakdown) and stalled (status driving but < 2 km/h for 3 sim-min).
The same (order, kind, severity) is never re-alerted within ALERT_COOLDOWN_MS.
"""
from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass, field
from typing import Callable, Optional

from apps.dispatcher import (causes_text, delivery_late_min, finite, fmt_min,
                             route_causes, valid_latlon)
from lib.config import Config
from lib.eta import eta_walk
from lib.sim import MIN_MS, SimClock, iso_utc, parse_iso_ms, wall_ms
from lib.trace import carry
from lib.travel import TrafficState
from lib.zones import zone_label, zone_of

log = logging.getLogger("dabba.slaguard")

STAGE = "slaguard"
CRITICAL_PCT = 70
WARNING_PCT = 40
CRITICAL_EXIT_PCT = 60
CLEAR_PCT = 30
STALL_KMH = 2.0
STALL_MS = 3 * MIN_MS
ALERT_COOLDOWN_MS = 3 * MIN_MS
MAX_TRACKED_ORDERS = 5000


@dataclass
class OrderWatch:
    order_id: str
    van_id: Optional[str] = None
    seq: Optional[int] = None
    area: str = "?"
    promise_ms: Optional[int] = None
    service_min: float = 3.0
    level: str = "none"                 # none | warning | critical
    risk_pct: int = 0
    peak_risk_pct: int = 0              # highest risk while critical
    plan_changed: bool = False          # plan changed since it went critical
    last_alert: dict = field(default_factory=dict)  # (kind, severity) -> sim ms


@dataclass
class VanWatch:
    van_id: str
    lat: Optional[float] = None
    lon: Optional[float] = None
    status: str = "idle"
    speed_kmh: float = 0.0
    slow_since: Optional[int] = None
    stall_alerted: bool = False
    stops: list = field(default_factory=list)   # latest plan stops (raw dicts)
    plan_trace: Optional[dict] = None
    fleet_trace: Optional[dict] = None


class SlaGuardApp:
    def __init__(self, cfg: Config, clock: Optional[SimClock] = None,
                 wall_fn: Callable[[], int] = wall_ms, out_topic: str = "alerts.raw") -> None:
        self.cfg = cfg
        self.clock = clock or SimClock(cfg.sim_speed)
        self.wall = wall_fn
        self.out_topic = out_topic
        self.bus = None
        self.traffic = TrafficState()
        self.vans: dict[str, VanWatch] = {}
        self.orders: dict[str, OrderWatch] = {}
        self.delivered: set[str] = set()
        self._seq = 0
        self.sent = 0

    def attach(self, bus) -> None:
        self.bus = bus

    def now(self) -> int:
        return self.clock.now_ms()

    # ---- input ------------------------------------------------------------
    def on_message(self, topic: str, msg: dict) -> None:
        if msg.get("simTs") is not None:
            self.clock.observe(msg.get("simTs"))
        if topic == "dispatch.plan":
            self.on_plan(msg)
        elif topic == "fleet.state":
            self.on_fleet(msg)
        elif topic == "traffic.raw":
            self.on_traffic(msg)
        elif topic == "orders.raw" and str(msg.get("type") or "").lower() == "delivered":
            self.on_delivered(msg)

    def _van(self, van_id) -> Optional[VanWatch]:
        if not isinstance(van_id, str) or not van_id.strip():
            return None
        van_id = van_id.strip()
        if van_id not in self.vans:
            if len(self.vans) >= 256:
                return None
            self.vans[van_id] = VanWatch(van_id)
        return self.vans[van_id]

    def _order(self, oid: str) -> OrderWatch:
        w = self.orders.get(oid)
        if w is None:
            if len(self.orders) >= MAX_TRACKED_ORDERS:  # drop the oldest entry
                self.orders.pop(next(iter(self.orders)))
            w = self.orders[oid] = OrderWatch(oid)
        return w

    def on_plan(self, msg: dict) -> None:
        v = self._van(msg.get("vanId"))
        stops = msg.get("stops")
        if v is None or not isinstance(stops, list):
            return
        clean = []
        for s in stops:
            if not isinstance(s, dict) or not isinstance(s.get("orderId"), str):
                continue
            if valid_latlon(s.get("lat"), s.get("lon")) is None:
                continue
            if s["orderId"] in self.delivered:
                continue
            clean.append(s)
        decision = msg.get("decision") if isinstance(msg.get("decision"), dict) else {}
        touched = decision.get("orderId") if decision.get("action") in ("move", "resequence") else None
        for i, s in enumerate(clean, start=1):
            w = self._order(s["orderId"])
            moved = w.van_id is not None and (w.van_id != v.van_id or w.seq != i)
            if w.level == "critical" and (moved or touched == w.order_id):
                w.plan_changed = True
            w.van_id, w.seq = v.van_id, i
            w.area = str(s.get("area") or w.area)
            p = parse_iso_ms(s.get("promiseBy"))
            w.promise_ms = p if p is not None else w.promise_ms
            w.service_min = finite(s.get("serviceMin"), w.service_min)
        v.stops = clean
        v.plan_trace = {"trace": msg.get("trace")}
        self.evaluate(v, v.plan_trace)  # no-op until the van's live position is known

    def on_fleet(self, msg: dict) -> None:
        v = self._van(msg.get("vanId"))
        p = valid_latlon(msg.get("lat"), msg.get("lon"))
        if v is None or p is None:
            return
        v.lat, v.lon = p
        v.status = str(msg.get("status") or "driving")
        v.speed_kmh = finite(msg.get("speedKmh"), 0.0)
        v.fleet_trace = {"trace": msg.get("trace")}
        now = self.now()
        if v.status == "driving" and v.speed_kmh < STALL_KMH:
            if v.slow_since is None:
                v.slow_since = now
            elif not v.stall_alerted and now - v.slow_since >= STALL_MS:
                v.stall_alerted = True
                where = zone_label(str(msg.get("zoneId") or zone_of(*p)))
                mins = (now - v.slow_since) / MIN_MS
                self.emit("stalled", "warning", v.fleet_trace, van_id=v.van_id,
                          message=(f"{v.van_id} stalled near {where}: "
                                   f"{fmt_min(v.speed_kmh)} km/h for {fmt_min(mins)} min"))
        else:
            v.slow_since, v.stall_alerted = None, False

    def on_traffic(self, msg: dict) -> None:
        now = self.now()
        ev = self.traffic.apply(msg, now)
        if ev is None or str(msg.get("kind") or "").lower() != "breakdown" or not ev.van_id:
            return
        v = self._van(ev.van_id)
        n = len(v.stops) if v else 0
        where = ""
        if v is not None and v.lat is not None:
            where = f" near {zone_label(zone_of(v.lat, v.lon))}"
        mins = max(0.0, (ev.until_ms - max(now, ev.start_ms)) / MIN_MS)
        impact = (f"{n} stop(s) being re-routed to other vans" if n
                  else "no open stops affected")
        self.emit("breakdown", "critical", {"trace": msg.get("trace")}, van_id=ev.van_id,
                  key=ev.event_id,
                  message=f"{ev.van_id} broke down{where} for {fmt_min(mins)} min — {impact}")

    def on_delivered(self, msg: dict) -> None:
        oid = msg.get("orderId")
        if not isinstance(oid, str) or oid in self.delivered:
            return
        self.delivered.add(oid)
        if len(self.delivered) > MAX_TRACKED_ORDERS * 2:
            self.delivered.clear()  # bounded memory; replays this old are harmless
        w = self.orders.pop(oid, None)
        for v in self.vans.values():
            v.stops = [s for s in v.stops if s.get("orderId") != oid]
        late = delivery_late_min(msg, w.promise_ms if w else None, self.now())
        if late is None or late <= 0:
            return
        van = msg.get("vanId") if isinstance(msg.get("vanId"), str) else (w.van_id if w else None)
        area = w.area if w else str(msg.get("area") or "?")
        self.emit("late_delivered", "warning", {"trace": msg.get("trace")}, van_id=van,
                  order_id=oid, predicted_late=late,
                  message=f"{oid} ({area}) delivered {fmt_min(late)} min late by {van or 'van'}")

    # ---- risk evaluation ----------------------------------------------------
    def evaluate(self, v: VanWatch, src: Optional[dict]) -> None:
        if not v.stops or v.lat is None:
            return
        now = self.now()
        delay = 0.0
        until = self.traffic.breakdown_until(v.van_id, now)
        if until:
            delay = (until - now) / MIN_MS
        stops = []
        for s in v.stops:
            w = self.orders.get(s["orderId"])
            stops.append({"orderId": s["orderId"], "lat": float(s["lat"]), "lon": float(s["lon"]),
                          "promise_ms": w.promise_ms if w else None,
                          "serviceMin": w.service_min if w else 3.0})
        etas = eta_walk(v.lat, v.lon, stops, now, self.traffic, delay)
        for idx, e in enumerate(etas):
            w = self.orders.get(e.order_id)
            if w is None or w.promise_ms is None:
                continue
            self._transition(w, e, v, stops, idx, src, now)

    def _transition(self, w: OrderWatch, e, v: VanWatch, stops, idx, src, now) -> None:
        r = e.risk_pct
        w.risk_pct = r
        late = e.late_min
        cause = causes_text(route_causes(v.lat, v.lon, stops, idx, now, self.traffic))
        suffix = f" · {cause}" if cause else ""
        tag = f"{w.order_id} ({w.area})"
        if r >= CRITICAL_PCT:
            if w.level != "critical":
                w.level, w.plan_changed, w.peak_risk_pct = "critical", False, r
                pace = (f"{fmt_min(late)} min late at current pace" if late >= 0.5
                        else f"only {fmt_min(max(0.0, e.slack_min or 0.0))} min slack on {v.van_id}")
                self.emit("sla_risk", "critical", src, van_id=v.van_id, order_id=w.order_id,
                          risk=r, predicted_late=late, order=w,
                          message=f"{tag} {pace} — {r}% risk{suffix}")
            w.peak_risk_pct = max(w.peak_risk_pct, r)
        elif r < CLEAR_PCT:
            if w.level == "critical" and w.plan_changed:
                self.emit("breach_avoided", "info", src, van_id=v.van_id, order_id=w.order_id,
                          risk=r, predicted_late=0.0, order=w,
                          extra={"riskBefore": w.peak_risk_pct, "riskAfter": r},
                          message=(f"{tag} back on track on {v.van_id} after re-plan — "
                                   f"risk {w.peak_risk_pct}% → {r}%"))
            w.level, w.plan_changed = "none", False
        elif r >= WARNING_PCT:
            if w.level == "none":
                w.level = "warning"
                slack = e.slack_min if e.slack_min is not None else 0.0
                self.emit("sla_risk", "warning", src, van_id=v.van_id, order_id=w.order_id,
                          risk=r, predicted_late=late, order=w,
                          message=(f"{tag} slack down to {fmt_min(max(0.0, slack))} min on "
                                   f"{v.van_id} — {r}% risk{suffix}"))
            elif w.level == "critical" and r < CRITICAL_EXIT_PCT:
                w.level = "warning"  # silent downgrade (hysteresis)

    # ---- output -----------------------------------------------------------
    def emit(self, kind: str, severity: str, src: Optional[dict], message: str,
             van_id: Optional[str] = None, order_id: Optional[str] = None,
             risk: Optional[int] = None, predicted_late: Optional[float] = None,
             order: Optional[OrderWatch] = None, key: Optional[str] = None,
             extra: Optional[dict] = None) -> Optional[dict]:
        now = self.now()
        if order is not None:
            last = order.last_alert.get((kind, severity))
            if last is not None and now - last < ALERT_COOLDOWN_MS:
                return None
            order.last_alert[(kind, severity)] = now
        self._seq += 1
        basis = f"{kind}|{key or order_id or van_id}|{now}|{self._seq}"
        alert = {"v": 1, "alertId": "ALR-" + hashlib.sha1(basis.encode()).hexdigest()[:12],
                 "ts": iso_utc(self.wall()), "simTs": iso_utc(now), "severity": severity,
                 "kind": kind, "vanId": van_id, "orderId": order_id, "riskPct": risk,
                 "predictedLateMin": None if predicted_late is None else round(predicted_late, 1),
                 "message": message, "source": STAGE}
        if order is not None:
            alert["area"] = order.area
        if extra:
            alert.update(extra)
        carry(src, alert, STAGE, self.wall())
        self.sent += 1
        if self.bus is not None:
            self.bus.publish(self.out_topic, alert["alertId"], alert)
        log.debug("alert %s %s %s", severity, kind, message)
        return alert

    def on_tick(self, now_ms: int) -> None:
        now = self.now()
        self.traffic.expire(now)
        for v in list(self.vans.values()):
            self.evaluate(v, v.fleet_trace or v.plan_trace)


def build(cfg: Config):
    in_topics = cfg.topics_in(["fleet.state", "dispatch.plan", "traffic.raw", "orders.raw"])
    out_topics = cfg.topics_out(["alerts.raw"])
    return SlaGuardApp(cfg, out_topic=out_topics[0]), in_topics, out_topics, min(cfg.tick_ms, 2000)
