"""Time-bounded local search over the whole fleet's plans.

1. relocate: for each at-risk stop (risk >= threshold), try moving it to the
   cheapest feasible position on another van.
2. 2-opt: per van, reverse sub-sequences of the unlocked part of the route.

A move is accepted only if the fleet cost (sum of lib.insertion.route_cost totals)
drops by at least `accept_min` minutes, so the result is never worse than the
input. The search stops when the wall-clock budget (default 150 ms) runs out.

Guard rails (CONTRACT "Replan triggers"):
* never relocate an order whose current van is within 0.5 km of it
* `can_move(order_id, from_van_id)` hook lets the dispatcher apply its
  "1 move per order per 5 sim-min" cooldown.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Callable, Optional, Sequence

from lib.insertion import (RouteCost, VanPlan, can_carry, cheapest_insertion, remove_stop,
                           route_cost, stop_items)
from lib.sim import MIN_MS
from lib.travel import TrafficState

DEFAULT_BUDGET_MS = 150
DEFAULT_ACCEPT_MIN = 1.5
DEFAULT_RISK_THRESHOLD = 0.5
NEAR_VAN_KM = 0.5


@dataclass
class SearchResult:
    vans: list                    # new VanPlan list (inputs are not mutated)
    moves: list = field(default_factory=list)  # decision dicts, see _move()
    cost_before: float = 0.0
    cost_after: float = 0.0
    elapsed_ms: float = 0.0

    @property
    def improved(self) -> bool:
        return bool(self.moves)

    @property
    def gain_min(self) -> float:
        return self.cost_before - self.cost_after


def fleet_cost(vans: Sequence[VanPlan], now_ms: int,
               traffic: Optional[TrafficState] = None) -> float:
    return sum(route_cost(v, None, now_ms, traffic).total for v in vans)


def _move(action, order_id, from_van, to_van, cost_delta, risk_before, risk_after,
          eta_before_ms: Optional[int] = None, eta_after_ms: Optional[int] = None) -> dict:
    """Decision dict in the dispatch.plan `decision` shape (minus `explain`).

    `deltaMin` is the change in the order's predicted arrival in real minutes
    (negative = it now arrives earlier). The planner's objective change, which mixes
    travel minutes with lateness and risk penalties, is kept as `costDeltaMin`."""
    eta_delta = None
    if eta_before_ms is not None and eta_after_ms is not None:
        eta_delta = round((eta_after_ms - eta_before_ms) / MIN_MS, 1)
    return {"action": action, "orderId": order_id, "fromVan": from_van, "toVan": to_van,
            "deltaMin": eta_delta, "costDeltaMin": round(cost_delta, 1),
            "riskBefore": int(round(risk_before * 100)),
            "riskAfter": int(round(risk_after * 100))}


def two_opt_van(van: VanPlan, now_ms: int, traffic: Optional[TrafficState],
                deadline: float, accept_min: float,
                cost: Optional[RouteCost] = None) -> tuple[VanPlan, Optional[dict], RouteCost]:
    """First-improvement 2-opt on the unlocked suffix. Returns (van, move|None, cost)."""
    cur = cost or route_cost(van, None, now_ms, traffic)
    stops = list(van.stops)
    lo = min(max(0, van.locked), len(stops))
    n = len(stops)
    first_changed = None
    risk_before = {e.order_id: e.risk for e in cur.etas}
    eta_before = {e.order_id: e.eta_ms for e in cur.etas}
    start_total = cur.total
    improved = True
    while improved and time.perf_counter() < deadline:
        improved = False
        for i in range(lo, n - 1):
            for j in range(i + 1, n):
                if time.perf_counter() >= deadline:
                    break
                cand = stops[:i] + stops[i:j + 1][::-1] + stops[j + 1:]
                c = route_cost(van, cand, now_ms, traffic)
                if c.total <= cur.total - accept_min:
                    stops, cur, improved = cand, c, True
                    if first_changed is None:
                        first_changed = stops[i].get("orderId")
                    break
            if improved:
                break
    if first_changed is None:
        return van, None, cur
    after = {e.order_id: e.risk for e in cur.etas}
    # Name the order that gains the most arrival time (that is what the dispatcher
    # sees on the card); fall back to the first reordered stop.
    gains = [(after_e.eta_ms - eta_before[after_e.order_id], after_e.order_id)
             for after_e in cur.etas if after_e.order_id in eta_before]
    best = min(gains, default=None)
    oid = best[1] if best is not None and best[0] < 0 else str(first_changed)
    move = _move("resequence", oid, van.van_id, van.van_id, cur.total - start_total,
                 risk_before.get(oid, 0.0), after.get(oid, 0.0),
                 eta_before.get(oid), next((e.eta_ms for e in cur.etas if e.order_id == oid), None))
    return van.copy(stops), move, cur


def improve(vans: Sequence[VanPlan], now_ms: int, traffic: Optional[TrafficState] = None,
            budget_ms: float = DEFAULT_BUDGET_MS, accept_min: float = DEFAULT_ACCEPT_MIN,
            risk_threshold: float = DEFAULT_RISK_THRESHOLD,
            can_move: Optional[Callable[[str, str], bool]] = None,
            do_two_opt: bool = True) -> SearchResult:
    """Run relocate + 2-opt within `budget_ms`. Never returns a costlier plan."""
    t0 = time.perf_counter()
    deadline = t0 + budget_ms / 1000.0
    plan = [v.copy() for v in vans]
    costs = {v.van_id: route_cost(v, None, now_ms, traffic) for v in plan}
    before = sum(c.total for c in costs.values())
    moves: list[dict] = []

    # ---- 1. relocate at-risk orders --------------------------------------
    candidates = []
    for v in plan:
        for idx, e in enumerate(costs[v.van_id].etas):
            if idx >= v.locked and e.risk >= risk_threshold:
                candidates.append((e.risk, v.van_id, e.order_id))
    candidates.sort(reverse=True)  # riskiest first

    by_id = {v.van_id: v for v in plan}
    for _risk, from_id, oid in candidates:
        if time.perf_counter() >= deadline:
            break
        src = by_id[from_id]
        idx = next((i for i, s in enumerate(src.stops) if s.get("orderId") == oid), None)
        if idx is None or idx < src.locked:
            continue  # already moved / now locked
        stop = src.stops[idx]
        if src.distance_to_km(stop) <= NEAR_VAN_KM:
            continue
        if can_move is not None and not can_move(oid, from_id):
            continue
        risk_before = costs[from_id].etas[idx].risk
        eta_before = costs[from_id].etas[idx].eta_ms
        remaining, _ = remove_stop(src.stops, oid)
        src_after = route_cost(src, remaining, now_ms, traffic)
        others = [v for v in plan if v.van_id != from_id and v.available
                  and can_carry(v, stop_items(stop))]
        ins = cheapest_insertion(stop, others, now_ms, traffic, base_costs=costs)
        if ins is None:
            continue
        old = costs[from_id].total + costs[ins.van_id].total
        new = src_after.total + ins.cost.total
        if new <= old - accept_min:
            by_id[from_id] = src.copy(remaining)
            by_id[ins.van_id] = by_id[ins.van_id].copy(ins.new_stops)
            costs[from_id], costs[ins.van_id] = src_after, ins.cost
            plan = [by_id[v.van_id] for v in plan]
            moves.append(_move("move", oid, from_id, ins.van_id, new - old,
                               risk_before, ins.eta.risk, eta_before, ins.eta.eta_ms))

    # ---- 2. 2-opt per van ------------------------------------------------
    if do_two_opt:
        for i, v in enumerate(plan):
            if time.perf_counter() >= deadline:
                break
            if len(v.stops) - v.locked < 2:
                continue  # nothing to reorder
            nv, mv, c = two_opt_van(v, now_ms, traffic, deadline, accept_min, costs[v.van_id])
            if mv is not None:
                plan[i] = nv
                costs[v.van_id] = c
                moves.append(mv)

    after = sum(costs[v.van_id].total for v in plan)
    if after > before:  # defensive: cannot happen given acceptance rule
        plan, after, moves = [v.copy() for v in vans], before, []
    return SearchResult(plan, moves, before, after, (time.perf_counter() - t0) * 1000.0)
