"""Container entrypoint: `ROLE=<role> python -m apps.main`.

Role module convention (also documented in CONTRACT.md):

    # apps/<role>.py
    def build(cfg: Config) -> tuple[app, in_topics, out_topics, tick_ms]

* `app` has `on_message(topic, msg)` and `on_tick(now_ms)`; optional
  `attach(bus)`, `on_start(now_ms)`, `on_stop()`.
* main calls `app.attach(bus)` if defined, otherwise sets `app.bus = bus`,
  then hands the app to `lib.bus.run_app`.
* in/out topics are SHORT names; build() should honour cfg.topics_in()/topics_out().

ROLE=bridge is delegated to `bridge.server.main()` so a single image can run
every Condense app and the bridge.
"""
from __future__ import annotations

import importlib
import logging
import re
import sys
import threading
from typing import Optional

from lib.bus import Bus, make_bus, run_app
from lib.config import Config, load_config, setup_logging

log = logging.getLogger("dabba.main")

_ROLE_RE = re.compile(r"^[a-z][a-z0-9_]*$")


def load_role(role: str):
    """Import apps.<role> (role validated to a plain identifier)."""
    if not role or not _ROLE_RE.match(role):
        raise ValueError(f"invalid ROLE {role!r}")
    return importlib.import_module(f"apps.{role}")


def build_role(cfg: Config, bus: Bus):
    """Import + build the role and attach the bus. Returns (app, in, out, tick_ms)."""
    module = load_role(cfg.role)
    if not hasattr(module, "build"):
        raise AttributeError(f"apps.{cfg.role} has no build(cfg)")
    app, in_topics, out_topics, tick_ms = module.build(cfg)
    if callable(getattr(app, "attach", None)):
        app.attach(bus)
    else:
        app.bus = bus
    return app, list(in_topics or []), list(out_topics or []), int(tick_ms or cfg.tick_ms)


def run_role(cfg: Config, bus: Optional[Bus] = None,
             stop_event: Optional[threading.Event] = None,
             from_beginning: bool = False) -> None:
    """Build and run one role until stopped (used by main and scripts/dev_all.py)."""
    bus = bus or make_bus(cfg)
    module = load_role(cfg.role)
    if not hasattr(module, "build") and callable(getattr(module, "run", None)):
        module.run(bus, cfg)  # legacy convention from the original layout sketch
        return
    app, in_topics, out_topics, tick_ms = build_role(cfg, bus)
    log.info("role=%s bus=%s in=%s out=%s", cfg.role, cfg.bus, in_topics, out_topics)
    run_app(app, bus, in_topics, cfg.group_id, tick_ms,
            from_beginning=from_beginning, stop_event=stop_event)


def main(argv: Optional[list] = None) -> int:
    cfg = load_config()
    setup_logging(cfg.log_level)
    if not cfg.role:
        log.error("ROLE is not set (one of gen, fleetstate, dispatcher, slaguard, echo, bridge)")
        return 2
    if cfg.role == "bridge":
        server = importlib.import_module("bridge.server")
        return int(server.main() or 0)
    bus = None
    try:
        bus = make_bus(cfg)
        run_role(cfg, bus)
        return 0
    except (ValueError, AttributeError, ImportError) as exc:
        log.error("cannot start role %r: %s", cfg.role, exc)
        return 2
    finally:
        if bus is not None:
            try:
                bus.close()
            except Exception:
                pass


if __name__ == "__main__":
    sys.exit(main())
