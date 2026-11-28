"""Run the whole Dabba pipeline in ONE process on the in-memory bus.

    python -m scripts.dev_all            # then open http://localhost:8080

Starts gen, fleetstate, dispatcher, slaguard and alertrouter (each in its own
thread via apps.main.run_role -> lib.bus.run_app) plus the bridge/dashboard,
all sharing lib.bus.shared_memory_bus(). Same code paths as the Condense
deployment, only the bus differs. Ctrl+C (or SIGTERM) stops everything.

Defaults for local runs (override with env vars): BUS=memory SIM_SPEED=4 SEED=42
SCENARIO=demo BRIDGE_PORT=8080. Every 10 s a one-line status is printed.
"""
from __future__ import annotations

import logging
import os
import signal
import sys
import threading
import time
from typing import Optional

DEV_DEFAULTS = {
    "BUS": "memory",
    "SIM_SPEED": "4",
    "SEED": "42",
    "SCENARIO": "demo",
    "BRIDGE_PORT": "8080",
}

# Order matters only for readability; every consumer group is pre-registered on
# the bus before any thread starts, so nothing gen publishes at start-up is lost.
PIPELINE_ROLES = ("alertrouter", "slaguard", "dispatcher", "fleetstate", "gen")
STATUS_EVERY_S = 10.0

log = logging.getLogger("dabba.dev_all")


def _apply_defaults() -> None:
    for key, value in DEV_DEFAULTS.items():
        if not os.environ.get(key, "").strip():
            os.environ[key] = value
    # dev_all is in-process by definition; a stray BUS=kafka in the shell would
    # make every role try to reach a broker.
    os.environ["BUS"] = "memory"


class StatusMonitor:
    """Listens to kpi.compare + alerts.raw on its own consumer group and
    prints one status line every STATUS_EVERY_S seconds."""

    def __init__(self, bus, cfg) -> None:
        self.bus = bus
        self.sub = bus.subscribe(["kpi.compare", "alerts.raw", "dispatch.plan"],
                                 cfg.group("devall.monitor"))
        self.kpi: Optional[dict] = None
        self.alerts = 0
        self.moves = 0
        self._last_count = getattr(bus, "published", 0)
        self._last_t = time.monotonic()

    def pump(self, timeout_ms: int) -> None:
        for topic, msg in self.sub.poll(timeout_ms):
            if topic == "kpi.compare":
                self.kpi = msg
            elif topic == "alerts.raw":
                self.alerts += 1
            elif topic == "dispatch.plan":
                dec = msg.get("decision") if isinstance(msg, dict) else None
                if isinstance(dec, dict) and dec.get("action") in ("move", "resequence"):
                    self.moves += 1

    def line(self) -> str:
        now = time.monotonic()
        count = getattr(self.bus, "published", 0)
        rate = (count - self._last_count) / max(1e-3, now - self._last_t)
        self._last_count, self._last_t = count, now
        k = self.kpi or {}
        d, n = k.get("dabba") or {}, k.get("naive") or {}

        def pct(arm: dict) -> str:
            if not arm.get("delivered"):
                return "  -  "
            return f"{arm.get('onTimePct', 0):5.1f}%"

        return (f"[dev_all] sim={str(k.get('simTs', '-'))[11:16]} bus={rate:5.1f} ev/s | "
                f"open={d.get('activeOrders', '-')} | on-time dabba={pct(d)} "
                f"({d.get('delivered', 0)}d/{d.get('late', 0)}l) naive={pct(n)} "
                f"({n.get('delivered', 0)}d/{n.get('late', 0)}l) | "
                f"breachesAvoided={k.get('breachesAvoided', 0)} moves={self.moves} "
                f"alerts={self.alerts} p50={k.get('p50LatencyMs', '-')}ms")


def main() -> int:
    _apply_defaults()
    from lib.bus import shared_memory_bus
    from lib.config import load_config, setup_logging
    from apps.main import load_role, run_role

    cfg = load_config()
    setup_logging(cfg.log_level)
    bus = shared_memory_bus(cfg.topic_prefix)
    stop = threading.Event()

    def _on_signal(signum, _frame):
        log.info("signal %s: stopping", signum)
        stop.set()

    for sig in (getattr(signal, "SIGINT", None), getattr(signal, "SIGTERM", None)):
        if sig is not None:
            try:
                signal.signal(sig, _on_signal)
            except (ValueError, OSError):
                pass

    # Pre-register every consumer group so early messages (gen's warm start)
    # are queued for consumers whose threads have not subscribed yet.
    role_cfgs = {role: cfg.for_role(role) for role in PIPELINE_ROLES}
    for role, rcfg in role_cfgs.items():
        _app, in_topics, _out, _tick = load_role(role).build(rcfg)
        if in_topics:
            bus.subscribe(list(in_topics), rcfg.group_id)

    from bridge.server import start_bridge
    from bridge.state import BRIDGE_TOPICS
    bus.subscribe(list(BRIDGE_TOPICS), cfg.group("bridge"))
    try:
        # local-only by default; DEV_ALL_HOST=0.0.0.0 exposes it on the LAN
        handle = start_bridge(bus, cfg, port=cfg.bridge_port,
                              host=os.environ.get("DEV_ALL_HOST", "127.0.0.1"))
    except RuntimeError as exc:
        log.error("%s (is another dev_all running? set BRIDGE_PORT)", exc)
        return 1
    monitor = StatusMonitor(bus, cfg)

    threads = []
    for role in PIPELINE_ROLES:
        t = threading.Thread(target=run_role, args=(role_cfgs[role], bus, stop),
                             name=f"role-{role}", daemon=True)
        t.start()
        threads.append(t)

    print(f"[dev_all] Dabba running: http://localhost:{handle.port}  "
          f"(SIM_SPEED={cfg.sim_speed:g} SEED={cfg.seed} SCENARIO={cfg.scenario}) Ctrl+C to stop",
          flush=True)
    next_status = time.monotonic() + STATUS_EVERY_S
    try:
        while not stop.is_set():
            monitor.pump(250)
            if time.monotonic() >= next_status:
                print(monitor.line(), flush=True)
                next_status += STATUS_EVERY_S
            dead = [t.name for t in threads if not t.is_alive()]
            if dead and not stop.is_set():
                log.error("role thread(s) exited unexpectedly: %s; stopping", ", ".join(dead))
                stop.set()
    except KeyboardInterrupt:
        stop.set()
    finally:
        stop.set()
        for t in threads:
            t.join(timeout=5)
        handle.stop()
        print("[dev_all] stopped", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
