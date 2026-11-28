"""ROLE=echo: Condense smoke test.

Consumes IN_TOPICS (default gps.raw), adds {"echo": true} and a trace hop, and
produces the message unchanged otherwise to every OUT_TOPICS (default fleet.state),
keeping the original key (vanId / orderId / eventId / alertId when present).
"""
from __future__ import annotations

import logging

from lib.config import Config
from lib.trace import add_hop

log = logging.getLogger("dabba.echo")

KEY_FIELDS = ("vanId", "orderId", "eventId", "alertId", "hubId")


class EchoApp:
    def __init__(self, out_topics: list[str]) -> None:
        self.out_topics = out_topics
        self.bus = None
        self.count = 0

    def attach(self, bus) -> None:
        self.bus = bus

    def on_message(self, topic: str, msg: dict) -> None:
        out = dict(msg)
        out["echo"] = True
        out["echoFrom"] = topic
        add_hop(out, "echo")
        key = next((str(msg[k]) for k in KEY_FIELDS if msg.get(k)), topic)
        for t in self.out_topics:
            self.bus.publish(t, key, out)
        self.count += 1

    def on_tick(self, now_ms: int) -> None:
        if self.count:
            log.info("echoed %d messages", self.count)
            self.count = 0


def build(cfg: Config):
    in_topics = cfg.topics_in(["gps.raw"])
    out_topics = cfg.topics_out(["fleet.state"])
    # never echo a topic into itself (infinite loop)
    out_topics = [t for t in out_topics if t not in in_topics]
    return EchoApp(out_topics), in_topics, out_topics, max(cfg.tick_ms, 5000)
