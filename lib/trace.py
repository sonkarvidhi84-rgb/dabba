"""Per-message pipeline trace: a list of {"stage", "ts_ms"} hops.

Each stage copies the input trace into its output and appends its own hop, so the
dashboard can draw a latency waterfall gen -> fleetstate -> dispatcher -> bridge.
"""
from __future__ import annotations

import time
from typing import Optional

MAX_HOPS = 16  # guard against unbounded growth in feedback loops


def _now_ms() -> int:
    return int(time.time() * 1000)


def _clean(trace) -> list[dict]:
    """Keep only well-formed hops from an untrusted trace value."""
    if not isinstance(trace, list):
        return []
    out = []
    for hop in trace:
        if isinstance(hop, dict) and isinstance(hop.get("stage"), str) \
                and isinstance(hop.get("ts_ms"), (int, float)) and not isinstance(hop.get("ts_ms"), bool):
            out.append({"stage": hop["stage"], "ts_ms": int(hop["ts_ms"])})
    return out[-MAX_HOPS:]


def add_hop(msg: dict, stage: str, ts_ms: Optional[int] = None) -> dict:
    """Append {"stage": stage, "ts_ms": now} to msg["trace"] (a fresh list). Returns msg."""
    trace = _clean(msg.get("trace"))
    trace.append({"stage": stage, "ts_ms": int(ts_ms if ts_ms is not None else _now_ms())})
    msg["trace"] = trace[-MAX_HOPS:]
    return msg


def carry(src: Optional[dict], dst: dict, stage: str, ts_ms: Optional[int] = None) -> dict:
    """Copy src's trace into dst, then add this stage's hop. Returns dst."""
    dst["trace"] = _clean((src or {}).get("trace"))
    return add_hop(dst, stage, ts_ms)


def first_hop_ms(msg: dict) -> Optional[int]:
    trace = _clean(msg.get("trace"))
    return trace[0]["ts_ms"] if trace else None


def latency_ms(msg: dict, now_ms: Optional[int] = None) -> Optional[int]:
    """Wall ms from the first hop to now (end-to-end pipeline latency)."""
    first = first_hop_ms(msg)
    if first is None:
        return None
    return max(0, int((now_ms if now_ms is not None else _now_ms()) - first))
