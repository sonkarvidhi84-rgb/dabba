"""Route ETA walk and SLA-breach risk.

From the van's live position, walking its stops in order:

    ETA_k   = now + start_delay + sum(leg_1..k) + sum(service_1..k-1)
    sigma_k = 0.6 * sqrt(sum legMin_1..k) + 0.8 * k      (x1.3 if the path so far
                                                          touches an active event)
    risk_k  = Phi((ETA_k - promise_k) / sigma_k)          (minutes)

ETA is the *arrival* at the stop; an order is on time if arrival <= promiseBy.

Stop dicts (shared with lib/insertion.py) use these keys:
    orderId, lat, lon, promise_ms (epoch ms; or "promiseBy" ISO string),
    serviceMin (default 3), items (default 1), priority ("express"|"standard")
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Optional, Sequence

from lib.sim import MIN_MS, iso_utc, parse_iso_ms
from lib.travel import TrafficState, leg_minutes

SIGMA_LEG_COEF = 0.6
SIGMA_STOP_COEF = 0.8
SIGMA_EVENT_BOOST = 1.3
MIN_SIGMA_MIN = 0.5
DEFAULT_SERVICE_MIN = 3.0


def normal_cdf(x: float) -> float:
    """Standard normal CDF via math.erf."""
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def risk_probability(eta_ms: float, promise_ms: Optional[float], sigma_min: float) -> float:
    """P(arrival later than promise) in 0..1. No promise -> 0."""
    if promise_ms is None:
        return 0.0
    sigma = max(MIN_SIGMA_MIN, sigma_min)
    return normal_cdf(((eta_ms - promise_ms) / MIN_MS) / sigma)


def stop_promise_ms(stop: dict) -> Optional[int]:
    p = stop.get("promise_ms")
    if isinstance(p, (int, float)) and not isinstance(p, bool) and math.isfinite(p):
        return int(p)
    return parse_iso_ms(stop.get("promiseBy"))


def stop_service_min(stop: dict) -> float:
    try:
        v = float(stop.get("serviceMin", DEFAULT_SERVICE_MIN))
        return v if math.isfinite(v) and v >= 0 else DEFAULT_SERVICE_MIN
    except (TypeError, ValueError):
        return DEFAULT_SERVICE_MIN


@dataclass
class StopEta:
    order_id: str
    seq: int                   # 1-based position in the route
    eta_ms: int                # arrival time (sim ms)
    promise_ms: Optional[int]
    leg_min: float             # travel minutes of the leg into this stop
    cum_leg_min: float         # travel minutes from start to this stop
    sigma_min: float
    risk: float                # 0..1
    slack_min: Optional[float]  # promise - eta (negative = predicted late)

    @property
    def risk_pct(self) -> int:
        return int(round(self.risk * 100))

    @property
    def late_min(self) -> float:
        return 0.0 if self.slack_min is None else max(0.0, -self.slack_min)

    def to_dict(self) -> dict:
        """Fields for a dispatch.plan stop (merge with the stop's own fields)."""
        return {"orderId": self.order_id, "seq": self.seq, "eta": iso_utc(self.eta_ms),
                "slackMin": None if self.slack_min is None else round(self.slack_min, 1),
                "riskPct": self.risk_pct}


def eta_walk(start_lat: float, start_lon: float, stops: Sequence[dict], now_ms: int,
             traffic: Optional[TrafficState] = None,
             start_delay_min: float = 0.0) -> list[StopEta]:
    """ETA + risk for each stop in order. `start_delay_min` covers time before the
    van can leave (remaining dwell at a stop, breakdown). Travel is time-dependent:
    each leg is evaluated at its own departure time, so a jam that ends mid-route
    only slows the legs driven while it is active."""
    out: list[StopEta] = []
    t = float(now_ms) + max(0.0, start_delay_min) * MIN_MS
    cum = 0.0
    touched = False
    plat, plon = start_lat, start_lon
    for k, stop in enumerate(stops, start=1):
        try:
            lat, lon = float(stop["lat"]), float(stop["lon"])
        except (KeyError, TypeError, ValueError):
            lat, lon = plat, plon  # malformed stop: treat as zero-length leg
        leg = leg_minutes(plat, plon, lat, lon, int(t), traffic)
        if traffic is not None and not touched:
            touched = traffic.touches(plat, plon, lat, lon, int(t))
        cum += leg
        t += leg * MIN_MS
        sigma = SIGMA_LEG_COEF * math.sqrt(cum) + SIGMA_STOP_COEF * k
        if touched:
            sigma *= SIGMA_EVENT_BOOST
        sigma = max(MIN_SIGMA_MIN, sigma)
        promise = stop_promise_ms(stop)
        slack = None if promise is None else (promise - t) / MIN_MS
        out.append(StopEta(order_id=str(stop.get("orderId", "")), seq=k, eta_ms=int(t),
                           promise_ms=promise, leg_min=leg, cum_leg_min=cum,
                           sigma_min=sigma, risk=risk_probability(t, promise, sigma),
                           slack_min=slack))
        t += stop_service_min(stop) * MIN_MS
        plat, plon = lat, lon
    return out


def max_risk(etas: Sequence[StopEta]) -> float:
    return max((e.risk for e in etas), default=0.0)


def avg_slack_min(etas: Sequence[StopEta]) -> Optional[float]:
    vals = [e.slack_min for e in etas if e.slack_min is not None]
    return sum(vals) / len(vals) if vals else None
