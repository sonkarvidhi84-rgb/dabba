"""Travel-time model shared by gen (moving vans), the dispatcher and the naive shadow.

    legMin = km * ROAD_FACTOR / (baseSpeed * trafficFactor) * 60

* km            haversine distance (vans move along straight segments)
* ROAD_FACTOR   1.25: real streets are ~25% longer than the straight line
* baseSpeed     arterial 16 km/h, interior 20 km/h, night (22:00-06:00 IST) 30 km/h
* trafficFactor min speedFactor over active events covering the point
                (jam polygons; rain is CITY-wide 0.7); 1.0 when no event

Legs are evaluated piecewise (sub-segments <= 0.5 km, each with its own midpoint
speed) so a leg that only clips a jam polygon is slowed only for that part. For a
short leg this reduces exactly to the single-midpoint formula in CONTRACT.md.

IMPORTANT for movers (gen, naive shadow): straight-line progress per hour that is
consistent with leg_minutes() is `crow_speed_kmh()` = road speed / ROAD_FACTOR.
`road_speed_kmh()` is the speedometer value to report as speedKmh.
"""
from __future__ import annotations

import logging
import math
from dataclasses import dataclass, field
from typing import Iterable, Optional

from lib.geo import haversine_km, interpolate, point_in_polygon, segment_touches_polygon
from lib.sim import MIN_MS, parse_iso_ms, sim_hour_ist
from lib.zones import HOTSPOTS, ROAD_ARTERIAL, road_class, zone_label

log = logging.getLogger("dabba.travel")

ROAD_FACTOR = 1.25
SPEED_ARTERIAL_KMH = 16.0
SPEED_INTERIOR_KMH = 20.0
SPEED_NIGHT_KMH = 30.0
NIGHT_START_H = 22.0
NIGHT_END_H = 6.0
MIN_FACTOR = 0.05          # never let a jam stop time entirely (avoids div-by-zero)
CITY_ZONE = "CITY"
RAIN_FACTOR = 0.7
SUBSEGMENT_KM = 0.5
AREA_KINDS = ("jam", "rain")


def is_night(sim_ms: int) -> bool:
    h = sim_hour_ist(sim_ms)
    return h >= NIGHT_START_H or h < NIGHT_END_H


def base_speed_kmh(lat: float, lon: float, sim_ms: int) -> float:
    """Free-flow road speed at a point and sim time (no traffic events)."""
    if is_night(sim_ms):
        return SPEED_NIGHT_KMH
    return SPEED_ARTERIAL_KMH if road_class(lat, lon) == ROAD_ARTERIAL else SPEED_INTERIOR_KMH


def road_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Estimated on-road distance (haversine x ROAD_FACTOR) - use for routeKm / km KPIs."""
    return haversine_km(lat1, lon1, lat2, lon2) * ROAD_FACTOR


# --------------------------------------------------------------------------
# Traffic events
# --------------------------------------------------------------------------
def _clamp_factor(value, default: float = 1.0) -> float:
    try:
        f = float(value)
    except (TypeError, ValueError):
        return default
    if not math.isfinite(f):
        return default
    return max(MIN_FACTOR, min(1.0, f))


@dataclass
class TrafficEvent:
    event_id: str
    kind: str                       # jam | rain | breakdown
    zone_id: str
    speed_factor: float
    start_ms: int
    until_ms: int
    label: str = ""
    polygon: Optional[list] = None  # [[lon, lat], ...]; None = city-wide (rain) or n/a
    van_id: Optional[str] = None
    source: str = "scenario"

    @property
    def city_wide(self) -> bool:
        return self.kind == "rain" or (self.zone_id == CITY_ZONE and self.polygon is None)

    @property
    def affects_area(self) -> bool:
        """Breakdowns stop one van; they do not slow an area."""
        return self.kind in AREA_KINDS

    def active(self, sim_ms: int) -> bool:
        return self.start_ms <= sim_ms < self.until_ms

    def covers(self, lat: float, lon: float) -> bool:
        if not self.affects_area:
            return False
        if self.city_wide:
            return True
        return bool(self.polygon) and point_in_polygon(lat, lon, self.polygon)

    def touches_segment(self, lat1, lon1, lat2, lon2) -> bool:
        if not self.affects_area:
            return False
        if self.city_wide:
            return True
        return bool(self.polygon) and segment_touches_polygon(lat1, lon1, lat2, lon2, self.polygon)

    def to_dict(self) -> dict:
        return {"eventId": self.event_id, "kind": self.kind, "zoneId": self.zone_id,
                "label": self.label, "speedFactor": self.speed_factor,
                "startMs": self.start_ms, "untilMs": self.until_ms,
                "polygon": self.polygon, "vanId": self.van_id, "source": self.source}

    @classmethod
    def from_msg(cls, msg: dict, now_ms: Optional[int] = None) -> Optional["TrafficEvent"]:
        """Parse a traffic.raw message (kind jam|rain|breakdown). Returns None if
        invalid or kind == 'clear'. Missing polygon for a known hotspot zone is
        filled from lib.zones.HOTSPOTS."""
        if not isinstance(msg, dict):
            return None
        kind = str(msg.get("kind") or "").lower()
        if kind not in ("jam", "rain", "breakdown"):
            return None
        event_id = str(msg.get("eventId") or "").strip()
        if not event_id:
            return None
        start = parse_iso_ms(msg.get("simTs"))
        if start is None:
            start = now_ms if now_ms is not None else 0
        elif now_ms is not None and start > now_ms:
            # A follower's clock may trail the producer's by a few sim-seconds; an
            # event we have received is already happening, so it starts now here.
            start = now_ms
        until = parse_iso_ms(msg.get("until"))
        if until is None:
            try:
                dur = float(msg.get("durationMin") or 0)
            except (TypeError, ValueError):
                dur = 0.0
            dur = dur if math.isfinite(dur) and dur > 0 else 15.0
            until = int(start + dur * MIN_MS)
        zone_id = str(msg.get("zoneId") or (CITY_ZONE if kind == "rain" else ""))
        polygon = msg.get("polygon")
        if not (isinstance(polygon, list) and len(polygon) >= 3):
            polygon = HOTSPOTS[zone_id]["polygon"] if zone_id in HOTSPOTS else None
        if kind == "jam" and polygon is None:
            log.warning("jam %s has no polygon and unknown zone %r; ignoring", event_id, zone_id)
            return None
        default_factor = RAIN_FACTOR if kind == "rain" else (0.0 if kind == "breakdown" else 0.3)
        factor = _clamp_factor(msg.get("speedFactor"), default_factor) \
            if kind != "breakdown" else 0.0
        return cls(event_id=event_id, kind=kind, zone_id=zone_id or CITY_ZONE,
                   speed_factor=factor, start_ms=int(start), until_ms=int(until),
                   label=str(msg.get("label") or zone_label(zone_id)),
                   polygon=None if kind == "rain" else polygon,
                   van_id=(str(msg["vanId"]) if msg.get("vanId") else None),
                   source=str(msg.get("source") or "scenario"))


class TrafficState:
    """Active traffic events keyed by eventId. Feed it every traffic.raw message
    with `apply()`, call `expire(now)` periodically (queries also ignore expired
    events, so expire() is only housekeeping)."""

    def __init__(self) -> None:
        self.events: dict[str, TrafficEvent] = {}

    def apply(self, msg: dict, now_ms: Optional[int] = None) -> Optional[TrafficEvent]:
        """Add/replace an event, or end one for kind 'clear' (by eventId; only a
        clear *without* an eventId ends every event in zoneId / for vanId).
        Returns the started event, or the removed one for 'clear', else None.

        A clear naming an eventId we no longer hold (already expired locally) is a
        no-op: falling back to the zone there would wrongly end a newer event in
        the same zone, e.g. a dashboard rain injected while a scenario rain ends."""
        if not isinstance(msg, dict):
            return None
        if str(msg.get("kind") or "").lower() == "clear":
            eid = str(msg.get("eventId") or "").strip()
            if eid:
                return self.events.pop(eid, None)
            ended = None
            zone, van = msg.get("zoneId"), msg.get("vanId")
            for k, ev in list(self.events.items()):
                if (zone and ev.zone_id == zone) or (van and ev.van_id == van):
                    ended = self.events.pop(k)
            return ended
        ev = TrafficEvent.from_msg(msg, now_ms)
        if ev is not None:
            self.events[ev.event_id] = ev
        return ev

    def expire(self, now_ms: int) -> list[TrafficEvent]:
        gone = [ev for ev in self.events.values() if ev.until_ms <= now_ms]
        for ev in gone:
            self.events.pop(ev.event_id, None)
        return gone

    def active(self, now_ms: int) -> list[TrafficEvent]:
        return [ev for ev in self.events.values() if ev.active(now_ms)]

    def area_events(self, now_ms: int) -> list[TrafficEvent]:
        return [ev for ev in self.events.values() if ev.affects_area and ev.active(now_ms)]

    def factor_at(self, lat: float, lon: float, now_ms: int) -> float:
        """Traffic speed factor at a point (min over covering events; 1.0 if none)."""
        f = 1.0
        for ev in self.events.values():
            if ev.affects_area and ev.active(now_ms) and ev.covers(lat, lon):
                f = min(f, ev.speed_factor)
        return f

    def events_at(self, lat: float, lon: float, now_ms: int) -> list[str]:
        return [ev.event_id for ev in self.events.values()
                if ev.affects_area and ev.active(now_ms) and ev.covers(lat, lon)]

    def touches(self, lat1: float, lon1: float, lat2: float, lon2: float, now_ms: int) -> bool:
        """Does the straight segment cross any active area event (rain: always)?"""
        return any(ev.touches_segment(lat1, lon1, lat2, lon2) for ev in self.area_events(now_ms))

    def breakdown_until(self, van_id: str, now_ms: int) -> Optional[int]:
        """Sim ms until which `van_id` is broken down, or None."""
        ends = [ev.until_ms for ev in self.events.values()
                if ev.kind == "breakdown" and ev.van_id == van_id and ev.active(now_ms)]
        return max(ends) if ends else None

    def snapshot(self, now_ms: int) -> list[dict]:
        return [ev.to_dict() for ev in self.active(now_ms)]


# --------------------------------------------------------------------------
# Speeds and leg times
# --------------------------------------------------------------------------
def traffic_factor(lat: float, lon: float, sim_ms: int,
                   traffic: Optional[TrafficState] = None) -> float:
    return 1.0 if traffic is None else traffic.factor_at(lat, lon, sim_ms)


def road_speed_kmh(lat: float, lon: float, sim_ms: int,
                   traffic: Optional[TrafficState] = None) -> float:
    """Effective on-road speed (speedometer) = baseSpeed * trafficFactor."""
    return base_speed_kmh(lat, lon, sim_ms) * traffic_factor(lat, lon, sim_ms, traffic)


def crow_speed_kmh(lat: float, lon: float, sim_ms: int,
                   traffic: Optional[TrafficState] = None) -> float:
    """Straight-line progress rate consistent with leg_minutes() (road speed / 1.25)."""
    return road_speed_kmh(lat, lon, sim_ms, traffic) / ROAD_FACTOR


def leg_minutes(lat1: float, lon1: float, lat2: float, lon2: float, sim_ms: int,
                traffic: Optional[TrafficState] = None) -> float:
    """Travel minutes A -> B departing at sim_ms. traffic=None means free flow
    (what the naive dispatcher assumes when planning)."""
    d = haversine_km(lat1, lon1, lat2, lon2)
    if d <= 1e-9:
        return 0.0
    n = max(1, int(math.ceil(d / SUBSEGMENT_KM)))
    piece = d / n
    total = 0.0
    for i in range(n):
        mlat, mlon = interpolate(lat1, lon1, lat2, lon2, (i + 0.5) / n)
        speed = road_speed_kmh(mlat, mlon, sim_ms, traffic)
        total += piece * ROAD_FACTOR / max(speed, 0.1) * 60.0
    return total


def route_minutes(start: tuple[float, float], points: Iterable[tuple[float, float]],
                  sim_ms: int, traffic: Optional[TrafficState] = None) -> float:
    """Travel-only minutes along start -> points... (clock advances leg by leg)."""
    total = 0.0
    t = sim_ms
    plat, plon = start
    for lat, lon in points:
        leg = leg_minutes(plat, plon, lat, lon, int(t), traffic)
        total += leg
        t += leg * MIN_MS
        plat, plon = lat, lon
    return total


def route_road_km(start: tuple[float, float], points: Iterable[tuple[float, float]]) -> float:
    total = 0.0
    plat, plon = start
    for lat, lon in points:
        total += road_km(plat, plon, lat, lon)
        plat, plon = lat, lon
    return total
