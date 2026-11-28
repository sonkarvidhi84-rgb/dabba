"""Route cost and cheapest feasible insertion.

Route cost (minutes-equivalent) of one van's stop sequence:

    cost = routeMin + 3 * sum(latenessMin) + 4 * sum(risk * w)     w: express 2, standard 1

Insertion of a new order scores every feasible (van, position):

    delta = cost(with order) - cost(without) + 0.5 * loadImbalance

where loadImbalance = max(0, van load after insertion - fleet mean load after).
Feasible = van available (not broken down), position after the van's locked
prefix (stops it is already committed to), and load + items <= capacity (20).
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Iterable, Optional, Sequence

from lib.eta import StopEta, eta_walk
from lib.geo import haversine_km
from lib.sim import MIN_MS
from lib.travel import TrafficState

CAPACITY_ITEMS = 20
W_LATE = 3.0
W_RISK = 4.0
W_IMBALANCE = 0.5
PRIORITY_WEIGHT = {"express": 2.0, "standard": 1.0}


def stop_items(stop: dict) -> int:
    try:
        v = int(stop.get("items", 1))
        return v if v >= 0 else 1
    except (TypeError, ValueError):
        return 1


def priority_weight(stop: dict) -> float:
    return PRIORITY_WEIGHT.get(str(stop.get("priority", "standard")).lower(), 1.0)


@dataclass
class VanPlan:
    """A van as the planner sees it. `stops` are dicts (see lib/eta.py)."""
    van_id: str
    lat: float
    lon: float
    stops: list = field(default_factory=list)
    available: bool = True      # False while broken down: receives no new orders
    locked: int = 0             # leading stops that must keep their position
    busy_until_ms: int = 0      # cannot depart before this (dwelling / breakdown)
    capacity: int = CAPACITY_ITEMS

    @property
    def load(self) -> int:
        return sum(stop_items(s) for s in self.stops)

    def start_delay_min(self, now_ms: int) -> float:
        return max(0.0, (self.busy_until_ms - now_ms) / MIN_MS)

    def copy(self, stops: Optional[list] = None) -> "VanPlan":
        return VanPlan(self.van_id, self.lat, self.lon,
                       list(self.stops if stops is None else stops),
                       self.available, self.locked, self.busy_until_ms, self.capacity)

    def distance_to_km(self, stop: dict) -> float:
        try:
            return haversine_km(self.lat, self.lon, float(stop["lat"]), float(stop["lon"]))
        except (KeyError, TypeError, ValueError):
            return math.inf


@dataclass
class RouteCost:
    route_min: float      # travel minutes only
    late_min: float       # sum of predicted lateness
    risk_w: float         # sum of risk * priority weight
    etas: list            # list[StopEta]

    @property
    def total(self) -> float:
        return self.route_min + W_LATE * self.late_min + W_RISK * self.risk_w


def route_cost(van: VanPlan, stops: Optional[Sequence[dict]], now_ms: int,
               traffic: Optional[TrafficState] = None) -> RouteCost:
    stops = van.stops if stops is None else stops
    etas: list[StopEta] = eta_walk(van.lat, van.lon, stops, now_ms, traffic,
                                   van.start_delay_min(now_ms))
    route = sum(e.leg_min for e in etas)
    late = sum(e.late_min for e in etas)
    risk = sum(e.risk * priority_weight(s) for e, s in zip(etas, stops))
    return RouteCost(route, late, risk, etas)


@dataclass
class Insertion:
    van_id: str
    position: int          # index in the new stop list
    delta_cost: float      # incl. imbalance penalty
    detour_min: float      # extra travel minutes
    imbalance: float
    new_stops: list
    cost: RouteCost        # cost of the van's new route
    base_cost: RouteCost   # cost of the van's route before insertion

    @property
    def eta(self) -> StopEta:
        return self.cost.etas[self.position]


def can_carry(van: VanPlan, items: int) -> bool:
    return van.load + items <= van.capacity


def cheapest_insertion(order: dict, vans: Iterable[VanPlan], now_ms: int,
                       traffic: Optional[TrafficState] = None,
                       exclude: Sequence[str] = (),
                       base_costs: Optional[dict] = None) -> Optional[Insertion]:
    """Best feasible insertion of `order` (a stop dict) or None if no van can take it.

    `base_costs` optionally caches {van_id: RouteCost} of current routes.
    Vans listed in `exclude` are skipped (used by relocate)."""
    vans = list(vans)
    items = stop_items(order)
    pool = [v for v in vans if v.available]
    if not pool:
        return None
    mean_after = (sum(v.load for v in pool) + items) / len(pool)
    best: Optional[Insertion] = None
    for van in pool:
        if van.van_id in exclude or not can_carry(van, items):
            continue
        base = (base_costs or {}).get(van.van_id) or route_cost(van, None, now_ms, traffic)
        imbalance = max(0.0, van.load + items - mean_after)
        start = min(max(0, van.locked), len(van.stops))
        for pos in range(start, len(van.stops) + 1):
            cand = van.stops[:pos] + [order] + van.stops[pos:]
            c = route_cost(van, cand, now_ms, traffic)
            delta = c.total - base.total + W_IMBALANCE * imbalance
            if best is None or delta < best.delta_cost - 1e-9:
                best = Insertion(van.van_id, pos, delta, c.route_min - base.route_min,
                                 imbalance, cand, c, base)
    return best


def remove_stop(stops: Sequence[dict], order_id: str) -> tuple[list, Optional[dict]]:
    """Return (stops without order_id, removed stop or None)."""
    out, removed = [], None
    for s in stops:
        if removed is None and s.get("orderId") == order_id:
            removed = s
        else:
            out.append(s)
    return out, removed
