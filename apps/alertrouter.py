"""ROLE=alertrouter: fallback for the Condense Split utility.

Consumes alerts.raw and routes each alert by severity:
    critical          -> alerts.critical
    warning | info    -> alerts.info
Only needed if the Split utility is unavailable; the bridge also falls back to
reading alerts.raw directly. Messages are forwarded unchanged (key = alertId).
"""
from __future__ import annotations

import logging

from lib.config import Config

log = logging.getLogger("dabba.alertrouter")


class AlertRouterApp:
    def __init__(self, critical_topic: str = "alerts.critical",
                 info_topic: str = "alerts.info") -> None:
        self.critical_topic = critical_topic
        self.info_topic = info_topic
        self.bus = None
        self.routed = {"critical": 0, "info": 0}

    def attach(self, bus) -> None:
        self.bus = bus

    def on_message(self, topic: str, msg: dict) -> None:
        aid = msg.get("alertId")
        if not isinstance(aid, str) or not aid:
            log.warning("skipping alert without alertId")
            return
        critical = str(msg.get("severity") or "").lower() == "critical"
        self.bus.publish(self.critical_topic if critical else self.info_topic, aid, msg)
        self.routed["critical" if critical else "info"] += 1

    def on_tick(self, now_ms: int) -> None:
        if any(self.routed.values()):
            log.info("routed alerts: %s", self.routed)
            self.routed = {"critical": 0, "info": 0}


def build(cfg: Config):
    in_topics = cfg.topics_in(["alerts.raw"])
    out_topics = cfg.topics_out(["alerts.critical", "alerts.info"])
    crit = next((t for t in out_topics if "critical" in t), out_topics[0])
    info = next((t for t in out_topics if t != crit), out_topics[-1])
    return AlertRouterApp(crit, info), in_topics, out_topics, max(cfg.tick_ms, 10_000)
