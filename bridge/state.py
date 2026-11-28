"""In-memory view of the pipeline that the bridge serves to dashboards.

`BridgeState` is fed from the bus consumer thread (``ingest``) and read from the
aiohttp event loop (``snapshot`` / ``drain``). All access goes through one lock,
so it is safe to share between the two threads.

It keeps:
  * latest fleet.state per van, latest dispatch.plan per van
  * last 60 alerts (deduplicated by alertId across alerts.raw/critical/info)
  * latest kpi.compare and a KPI history (last 240 points) for the chart
  * active traffic events (cleared by kind=clear or by expiry against sim time)
  * last 40 dispatch decisions (plans whose ``decision`` is non-null), each with
    a bridge trace hop appended

Deltas produced by ``ingest`` are coalesced (latest fleet/plan per van, latest
kpi) until the server drains them, which it does at most 10 times a second.
"""
from __future__ import annotations

import hashlib
import json
import logging
import threading
import time
from collections import OrderedDict, deque
from datetime import datetime, timezone
from typing import Any, Optional

log = logging.getLogger("dabba.bridge.state")

MAX_ALERTS = 60
MAX_DECISIONS = 40
MAX_KPI_POINTS = 240
_SEEN_ALERT_IDS = 1000      # remember more ids than we display, so evicted alerts are not re-added
_SEEN_DECISIONS = 400
_CRIT_RISK_MEMORY = 2000

#: topics the bridge consumes (short names; the bus applies TOPIC_PREFIX)
BRIDGE_TOPICS = [
    "fleet.state",
    "dispatch.plan",
    "alerts.raw",
    "alerts.critical",
    "alerts.info",
    "kpi.compare",
    "traffic.raw",
]


def now_ms() -> int:
    return int(time.time() * 1000)


def parse_ts(value: Any) -> Optional[datetime]:
    """Parse an ISO-8601 timestamp ('Z' or offset) into an aware UTC datetime; None if unusable."""
    if not isinstance(value, str) or not value:
        return None
    try:
        dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _num(value: Any) -> Optional[float]:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    return None


class BridgeState:
    """Thread-safe snapshot + delta buffer. See module docstring."""

    def __init__(self, meta: Optional[dict] = None) -> None:
        self._lock = threading.Lock()
        self.meta = dict(meta or {})

        self.fleet: dict[str, dict] = {}
        self.plans: dict[str, dict] = {}
        self.alerts: "OrderedDict[str, dict]" = OrderedDict()
        self.kpi: Optional[dict] = None
        self.kpi_history: deque = deque(maxlen=MAX_KPI_POINTS)
        self.traffic: dict[str, dict] = {}
        self.decisions: "OrderedDict[str, dict]" = OrderedDict()

        self._seen_alerts: deque = deque(maxlen=_SEEN_ALERT_IDS)
        self._seen_alert_set: set = set()
        self._order_seq: dict[str, tuple] = {}         # orderId -> (vanId, seq) from the latest plan containing it
        self._crit_risk: "OrderedDict[str, float]" = OrderedDict()  # orderId -> peak critical risk
        self._decision_order: deque = deque(maxlen=_SEEN_DECISIONS)

        self.latest_sim: Optional[datetime] = None
        self.last_msg_wall_ms: Optional[int] = None
        self.msg_count = 0
        self.bad_count = 0
        self._arrivals: deque = deque()                 # wall ms of recent messages (rate estimate)

        # pending deltas, coalesced until drained
        self._p_fleet: "OrderedDict[str, dict]" = OrderedDict()
        self._p_plan: "OrderedDict[str, dict]" = OrderedDict()
        self._p_kpi: Optional[dict] = None
        self._p_traffic = False
        self._p_decisions: "OrderedDict[str, dict]" = OrderedDict()
        self._p_alerts: list = []

    # ------------------------------------------------------------------ ingest
    def ingest(self, topic: str, msg: Any) -> None:
        """Apply one bus message. Never raises: malformed input is logged and skipped."""
        if not isinstance(msg, dict):
            self.bad_count += 1
            log.warning("skip non-object message on %s", topic)
            return
        # Shallow copy: on a shared MemoryBus other apps may hold the same dict, and we
        # only ever add/replace top-level keys.
        msg = dict(msg)
        try:
            with self._lock:
                self._touch(msg)
                if topic == "fleet.state":
                    self._on_fleet(msg)
                elif topic == "dispatch.plan":
                    self._on_plan(msg)
                elif topic in ("alerts.raw", "alerts.critical", "alerts.info"):
                    self._on_alert(topic, msg)
                elif topic == "kpi.compare":
                    self._on_kpi(msg)
                elif topic == "traffic.raw":
                    self._on_traffic(msg)
                else:
                    log.debug("ignoring topic %s", topic)
        except (ValueError, TypeError, KeyError, AttributeError) as exc:  # contract violation: log + skip
            self.bad_count += 1
            log.warning("skip malformed message on %s: %s", topic, exc)
        except Exception:  # defensive: one bad message must never stop the consumer
            self.bad_count += 1
            log.exception("failed to ingest message on %s; skipped", topic)

    def _touch(self, msg: dict) -> None:
        wall = now_ms()
        self.last_msg_wall_ms = wall
        self.msg_count += 1
        self._arrivals.append(wall)
        while self._arrivals and wall - self._arrivals[0] > 10_000:
            self._arrivals.popleft()
        sim = parse_ts(msg.get("simTs"))
        if sim and (self.latest_sim is None or sim > self.latest_sim):
            self.latest_sim = sim
            self._expire_traffic()

    def _on_fleet(self, msg: dict) -> None:
        van = msg.get("vanId")
        if not isinstance(van, str) or not van:
            raise ValueError("fleet.state without vanId")
        self.fleet[van] = msg
        self._p_fleet[van] = msg

    def _on_plan(self, msg: dict) -> None:
        van = msg.get("vanId")
        if not isinstance(van, str) or not van:
            raise ValueError("dispatch.plan without vanId")
        stops = msg.get("stops")
        if not isinstance(stops, list):
            msg["stops"] = stops = []

        decision = msg.get("decision")
        if isinstance(decision, dict):
            self._record_decision(van, msg, decision, stops)

        for stop in stops:
            if isinstance(stop, dict) and isinstance(stop.get("orderId"), str):
                self._order_seq[stop["orderId"]] = (van, stop.get("seq"))
        if len(self._order_seq) > 5000:   # bound memory on long runs
            for key in list(self._order_seq)[:1000]:
                self._order_seq.pop(key, None)

        self.plans[van] = msg
        self._p_plan[van] = msg

    def _record_decision(self, van: str, plan: dict, decision: dict, stops: list) -> None:
        sig = json.dumps(decision, sort_keys=True, default=str)
        did = "DEC-" + hashlib.sha1(sig.encode("utf-8")).hexdigest()[:10]
        order_id = decision.get("orderId")
        to_van = decision.get("toVan") or van
        from_van = decision.get("fromVan")

        to_seq = None
        if van == to_van:
            for stop in stops:
                if isinstance(stop, dict) and stop.get("orderId") == order_id:
                    to_seq = stop.get("seq")
                    break

        existing = self.decisions.get(did)
        if existing is not None:
            # A move is announced on both vans' plans; enrich instead of duplicating.
            if existing.get("toSeq") is None and to_seq is not None:
                existing["toSeq"] = to_seq
                self._p_decisions[did] = existing
            return

        from_seq = None
        prev = self._order_seq.get(order_id) if isinstance(order_id, str) else None
        if prev and (from_van is None or prev[0] == from_van):
            from_seq = prev[1]

        trace = [h for h in (plan.get("trace") or []) if isinstance(h, dict)]
        trace.append({"stage": "bridge", "ts_ms": now_ms()})
        entry = {
            "id": did,
            "vanId": van,
            "planVersion": plan.get("planVersion"),
            "reason": plan.get("reason"),
            "ts": plan.get("ts"),
            "simTs": plan.get("simTs"),
            "decision": decision,
            "fromSeq": from_seq,
            "toSeq": to_seq,
            "trace": trace,
        }
        self.decisions[did] = entry
        while len(self.decisions) > MAX_DECISIONS:
            self.decisions.popitem(last=False)
        self._p_decisions[did] = entry

    def _on_alert(self, topic: str, msg: dict) -> None:
        aid = msg.get("alertId")
        if not isinstance(aid, str) or not aid:
            raise ValueError("alert without alertId")
        if aid in self._seen_alert_set:
            return  # dedup across alerts.raw / alerts.critical / alerts.info
        if len(self._seen_alerts) == self._seen_alerts.maxlen:
            self._seen_alert_set.discard(self._seen_alerts[0])
        self._seen_alerts.append(aid)
        self._seen_alert_set.add(aid)

        if msg.get("severity") not in ("critical", "warning", "info"):
            msg["severity"] = "critical" if topic == "alerts.critical" else "info"

        order_id = msg.get("orderId")
        risk = _num(msg.get("riskPct"))
        if isinstance(order_id, str):
            if msg.get("kind") == "sla_risk" and msg["severity"] == "critical" and risk is not None:
                self._crit_risk[order_id] = max(risk, self._crit_risk.get(order_id, 0.0))
                self._crit_risk.move_to_end(order_id)
                while len(self._crit_risk) > _CRIT_RISK_MEMORY:
                    self._crit_risk.popitem(last=False)
            elif msg.get("kind") == "breach_avoided" and msg.get("prevRiskPct") is None:
                # remember what the risk was before Dabba intervened (dashboard strikes it through)
                before = _num(msg.get("riskBefore"))
                if before is None:
                    before = self._crit_risk.pop(order_id, None)
                msg["prevRiskPct"] = before

        self.alerts[aid] = msg
        while len(self.alerts) > MAX_ALERTS:
            self.alerts.popitem(last=False)
        self._p_alerts.append(msg)

    def _on_kpi(self, msg: dict) -> None:
        self.kpi = msg
        self._p_kpi = msg
        dabba = msg.get("dabba") if isinstance(msg.get("dabba"), dict) else {}
        naive = msg.get("naive") if isinstance(msg.get("naive"), dict) else {}
        d, n = _num(dabba.get("onTimePct")), _num(naive.get("onTimePct"))
        if d is None and n is None:
            return
        point = {"simTs": msg.get("simTs"), "ts": msg.get("ts"), "dabba": d, "naive": n,
                 "dabbaKm": _num(dabba.get("km")), "naiveKm": _num(naive.get("km"))}
        if self.kpi_history and self.kpi_history[-1].get("simTs") == point["simTs"] and point["simTs"]:
            self.kpi_history[-1] = point
        else:
            self.kpi_history.append(point)
        msg["_point"] = point  # carried on the delta so clients can extend their chart

    def _on_traffic(self, msg: dict) -> None:
        kind = msg.get("kind")
        eid = msg.get("eventId")
        if kind == "clear":
            target = msg.get("clears") or msg.get("endsEventId") or eid
            if isinstance(target, str) and target:
                # by id only: an unknown id was already expired here, and a zone
                # fallback would wrongly end a newer event on the same zone
                self.traffic.pop(target, None)
            elif msg.get("zoneId"):
                # id-less clear: end every event on that zone
                for key in [k for k, e in self.traffic.items() if e.get("zoneId") == msg.get("zoneId")]:
                    self.traffic.pop(key, None)
            self._p_traffic = True
            return
        if kind not in ("jam", "rain", "breakdown"):
            raise ValueError(f"unknown traffic kind {kind!r}")
        if not isinstance(eid, str) or not eid:
            raise ValueError("traffic event without eventId")
        msg["_receivedMs"] = now_ms()
        self.traffic[eid] = msg
        self._p_traffic = True

    def _expire_traffic(self) -> None:
        if self.latest_sim is None:
            return
        for key, ev in list(self.traffic.items()):
            until = parse_ts(ev.get("until"))
            if until is not None and until < self.latest_sim:
                self.traffic.pop(key, None)
                self._p_traffic = True

    # ------------------------------------------------------------------- reads
    def _rate(self) -> float:
        if len(self._arrivals) < 2:
            return 0.0
        span = max(1.0, (now_ms() - self._arrivals[0]) / 1000.0)
        return round(len(self._arrivals) / span, 1)

    def health(self) -> dict:
        with self._lock:
            age = None if self.last_msg_wall_ms is None else now_ms() - self.last_msg_wall_ms
            return {"ok": True, "lastMsgAgeMs": age, "messages": self.msg_count,
                    "skipped": self.bad_count, "bridgeEventsPerSec": self._rate()}

    def latest_sim_ts(self) -> Optional[datetime]:
        with self._lock:
            return self.latest_sim

    def van_zone(self, van_id: str) -> Optional[str]:
        with self._lock:
            st = self.fleet.get(van_id) or {}
            zone = st.get("zoneId")
            return zone if isinstance(zone, str) else None

    def inject_context(self) -> dict:
        """What /api/inject needs to pick a target that will visibly matter:
        open stops per van, vans already broken down, zones already jammed, rain."""
        with self._lock:
            stops = {}
            for van, plan in self.plans.items():
                n = len([s for s in plan.get("stops") or [] if isinstance(s, dict)])
                stops[van] = n
            for van in self.fleet:
                stops.setdefault(van, 0)
            broken, jammed, rain = set(), set(), False
            for ev in self.traffic.values():
                kind = ev.get("kind")
                if kind == "breakdown" and isinstance(ev.get("vanId"), str):
                    broken.add(ev["vanId"])
                elif kind == "jam" and isinstance(ev.get("zoneId"), str):
                    jammed.add(ev["zoneId"])
                elif kind == "rain":
                    rain = True
            for van, plan in self.plans.items():
                if plan.get("available") is False:
                    broken.add(van)
            return {"stops": stops, "broken": broken, "jammed": jammed, "rain": rain}

    def snapshot(self) -> dict:
        """Full state for a freshly connected client (also served as GET /api/state)."""
        with self._lock:
            age = None if self.last_msg_wall_ms is None else now_ms() - self.last_msg_wall_ms
            return {
                "type": "snapshot",
                "serverMs": now_ms(),
                "meta": dict(self.meta, bridgeEventsPerSec=self._rate(), lastMsgAgeMs=age,
                             latestSimTs=iso(self.latest_sim) if self.latest_sim else None),
                "fleet": list(self.fleet.values()),
                "plans": list(self.plans.values()),
                "alerts": list(self.alerts.values()),
                "kpi": self.kpi,
                "kpiHistory": list(self.kpi_history),
                "traffic": list(self.traffic.values()),
                "decisions": list(self.decisions.values()),
            }

    def drain(self) -> list:
        """Pop pending deltas (coalesced) in a client-friendly order."""
        with self._lock:
            out: list = []
            if self._p_traffic:
                out.append({"type": "traffic", "data": list(self.traffic.values())})
            out.extend({"type": "plan", "data": p} for p in self._p_plan.values())
            out.extend({"type": "fleet", "data": f} for f in self._p_fleet.values())
            out.extend({"type": "decision", "data": d} for d in self._p_decisions.values())
            out.extend({"type": "alert", "data": a} for a in self._p_alerts)
            if self._p_kpi is not None:
                out.append({"type": "kpi", "data": self._p_kpi})
            self._p_traffic = False
            self._p_plan.clear()
            self._p_fleet.clear()
            self._p_decisions.clear()
            self._p_alerts = []
            self._p_kpi = None
            return out
