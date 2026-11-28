"""Dabba bridge: Condense topics -> dispatcher dashboard.

HTTP surface
  GET  /              dashboard (static files from ../dashboard)
  GET  /ws            WebSocket: one {"type":"snapshot",...} on connect, then
                      {"type":"batch","items":[{"type":"fleet"|"plan"|"alert"|"kpi"|"traffic"|"decision","data":...}]}
                      frames, flushed at most 10 times per second
  POST /api/inject    {"kind":"jam"|"rain"|"breakdown","zoneId"?,"vanId"?} -> publishes traffic.raw (source "dashboard")
                      breakdown without vanId: VAN-04 if it has open stops, else the busiest
                      running van; jam on an already-jammed zone: next free hotspot; rain while
                      raining: heavier (x0.55). The response's "note" says what was chosen.
  GET  /api/state     full JSON snapshot (same shape as the first /ws frame) + health
  GET  /api/zones     hotspot polygons + hub for the map
  GET  /healthz       {"ok":true,"lastMsgAgeMs":...}

Run standalone:   python -m bridge.server            (uses BUS / KAFKA_* env via lib.config + lib.bus)
Embed (dev_all):  handle = start_bridge(bus, cfg, port)   # own thread + event loop; handle.stop()
"""
from __future__ import annotations

import asyncio
import hmac
import itertools
import json
import logging
import math
import os
import re
import threading
import time
from datetime import timedelta, timezone, datetime
from pathlib import Path
from typing import Any, Optional

from aiohttp import WSMsgType, web

from bridge.state import BRIDGE_TOPICS, BridgeState, iso, now_ms

log = logging.getLogger("dabba.bridge")

DASHBOARD_DIR = Path(__file__).resolve().parent.parent / "dashboard"
FLUSH_INTERVAL_S = 0.1          # deltas go out at most 10 Hz
INJECT_COOLDOWN_S = 20.0        # per kind
SEND_TIMEOUT_S = 2.0            # a client slower than this is dropped
_STATIC_NAME = re.compile(r"^[A-Za-z0-9_.-]+\.(html|js|css|svg|png|ico|json|woff2?)$")
_FLUSHER = web.AppKey("flusher", asyncio.Task) if hasattr(web, "AppKey") else "flusher"
_VAN_ID = re.compile(r"^VAN-\d{1,3}$")
_ZONE_ID = re.compile(r"^[A-Z0-9_]{2,40}$")

# Inject presets (mirror the demo scenario in CONTRACT.md)
INJECT_PRESETS = {
    "jam": {"speedFactor": 0.3, "durationMin": 12, "zoneId": "SILK_BOARD"},
    "rain": {"speedFactor": 0.7, "durationMin": 12, "zoneId": "CITY"},
    "breakdown": {"speedFactor": 0.0, "durationMin": 20, "vanId": "VAN-04"},
}
DOWNPOUR_FACTOR = 0.55          # rain injected while rain is already falling


def choose_breakdown_van(preferred: str, stops: dict, broken: set) -> tuple[str, Optional[str]]:
    """Van to break down so the inject visibly matters: `preferred` (VAN-04) if it has
    open stops and is running, else the running van with the most open stops.
    Returns (vanId, note-for-the-toast or None)."""
    running = {v: n for v, n in stops.items() if v not in broken}
    if running.get(preferred, 0) > 0:
        return preferred, None
    busy = sorted(((n, v) for v, n in running.items() if n > 0), key=lambda t: (-t[0], t[1]))
    if busy:
        n, van = busy[0]
        why = "is already broken down" if preferred in broken else "has no open stops"
        return van, f"{preferred} {why}, so {van} (busiest van, {n} open stop{'s' if n != 1 else ''}) broke down"
    return preferred, None


def choose_jam_zone(requested: str, hotspots: list, jammed: set) -> tuple[str, Optional[str]]:
    """A second jam on an already-jammed junction changes nothing (the slowest event
    wins), so jam the next free hotspot instead and say so."""
    if requested not in jammed:
        return requested, None
    label = {z["zoneId"]: z["label"] for z in hotspots}
    for z in hotspots:
        if z["zoneId"] not in jammed:
            return z["zoneId"], (f"{label.get(requested, requested)} is already jammed, "
                                 f"so {z['label']} was jammed instead")
    return requested, None


# ---------------------------------------------------------------- config / bus
def _cfg(cfg: Any, attr: str, env: str, default: Any) -> Any:
    """Read a setting from the lib.config Config object, falling back to env, then default."""
    for name in (attr, attr.upper()):
        if cfg is not None and hasattr(cfg, name):
            value = getattr(cfg, name)
            if value not in (None, ""):
                return value
    value = os.environ.get(env)
    return value if value not in (None, "") else default


def load_config() -> Any:
    """Load lib.config's Config (imported lazily so the bridge module imports without lib)."""
    import lib.config as lc  # noqa: WPS433 (lazy on purpose)

    for name in ("load_config", "load", "from_env", "get_config"):
        fn = getattr(lc, name, None)
        if callable(fn):
            return fn()
    cls = getattr(lc, "Config", None)
    if cls is not None:
        if callable(getattr(cls, "from_env", None)):
            return cls.from_env()
        return cls()
    raise RuntimeError("lib.config exposes no Config loader")


def make_bus(cfg: Any) -> Any:
    """Build the Bus selected by BUS (kafka|memory) using whatever factory lib.bus provides."""
    import lib.bus as lb  # noqa: WPS433

    for name in ("make_bus", "create_bus", "get_bus", "bus_from_config", "build_bus"):
        fn = getattr(lb, name, None)
        if callable(fn):
            return fn(cfg)
    kind = str(_cfg(cfg, "bus", "BUS", "kafka")).lower()
    if kind == "memory":
        return lb.MemoryBus(cfg) if _accepts_arg(lb.MemoryBus) else lb.MemoryBus()
    import lib.kafka_bus as kb  # noqa: WPS433

    return kb.KafkaBus(cfg)


def _accepts_arg(cls: Any) -> bool:
    import inspect

    try:
        params = [p for p in inspect.signature(cls).parameters.values()
                  if p.default is inspect.Parameter.empty and p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)]
        return len(params) >= 1
    except (TypeError, ValueError):
        return False


# ---------------------------------------------------------------------- zones
def _square(lat: float, lon: float, r: float = 0.0055) -> list:
    """Closed octagon ring [[lon,lat],...] around a point (fallback geometry)."""
    ring = []
    for i in range(8):
        a = math.pi / 8 + i * math.pi / 4
        ring.append([round(lon + r * 1.03 * math.cos(a), 6), round(lat + r * math.sin(a), 6)])
    ring.append(ring[0])
    return ring


FALLBACK_HUB = {"id": "HSR-1", "label": "HSR-1 hub", "lat": 12.9116, "lon": 77.6446}
FALLBACK_HOTSPOTS = [
    {"zoneId": "SILK_BOARD", "label": "Silk Board junction", "polygon": _square(12.9177, 77.6238)},
    {"zoneId": "AGARA", "label": "Agara junction", "polygon": _square(12.9237, 77.6466, 0.0045)},
    {"zoneId": "IBBALUR", "label": "Ibbalur junction", "polygon": _square(12.9208, 77.6655, 0.0045)},
    {"zoneId": "SONY_WORLD", "label": "Sony World signal", "polygon": _square(12.9366, 77.6266, 0.004)},
]


def _get(obj: Any, *names: str) -> Any:
    for n in names:
        if isinstance(obj, dict) and n in obj:
            return obj[n]
        if not isinstance(obj, dict) and hasattr(obj, n):
            return getattr(obj, n)
    return None


def _norm_ring(poly: Any) -> Optional[list]:
    """Accept [[lon,lat],...] (or GeoJSON-ish nesting); return a closed [[lon,lat],...] or None."""
    if isinstance(poly, dict):
        poly = poly.get("coordinates")
    if isinstance(poly, list) and poly and isinstance(poly[0], list) and poly[0] and isinstance(poly[0][0], list):
        poly = poly[0]
    if not isinstance(poly, list) or len(poly) < 3:
        return None
    ring = []
    for pt in poly:
        if not (isinstance(pt, (list, tuple)) and len(pt) >= 2):
            return None
        a, b = float(pt[0]), float(pt[1])
        # tolerate [lat,lon] input: Bengaluru lon ~77, lat ~13
        ring.append([b, a] if a < 40 < b else [a, b])
    if ring[0] != ring[-1]:
        ring.append(ring[0])
    return ring


def zones_payload() -> dict:
    """Hotspot polygons + hub, from lib.zones when available, else built-in fallback."""
    hotspots, hub = [], None
    try:
        import lib.zones as lz  # noqa: WPS433

        raw = None
        for name in ("hotspots", "get_hotspots", "HOTSPOTS"):
            cand = getattr(lz, name, None)
            if cand is not None:
                raw = cand() if callable(cand) else cand
                break
        if isinstance(raw, dict):
            raw = [dict(v, zoneId=k) if isinstance(v, dict) else v for k, v in raw.items()]
        for item in raw or []:
            ring = _norm_ring(_get(item, "polygon", "poly", "ring"))
            zid = _get(item, "zoneId", "zone_id", "id", "name")
            if ring and zid:
                hotspots.append({"zoneId": str(zid), "label": str(_get(item, "label", "name") or zid), "polygon": ring})
        h = None
        for name in ("HUB", "hub", "get_hub"):
            cand = getattr(lz, name, None)
            if cand is not None:
                h = cand() if callable(cand) else cand
                break
        if isinstance(h, (list, tuple)) and len(h) >= 2:
            hub = dict(FALLBACK_HUB, lat=float(h[0]), lon=float(h[1]))
        elif h is not None and _get(h, "lat") is not None:
            hub = dict(FALLBACK_HUB, lat=float(_get(h, "lat")), lon=float(_get(h, "lon", "lng")))
    except Exception as exc:  # lib not present yet, or a shape we do not understand
        log.debug("lib.zones unavailable (%s); using fallback zones", exc)
    return {"hub": hub or FALLBACK_HUB, "hotspots": hotspots or FALLBACK_HOTSPOTS,
            "source": "lib.zones" if hotspots else "fallback"}


# --------------------------------------------------------------------- inject
_event_seq = itertools.count(1)


def build_inject_event(kind: str, zone_id: Optional[str], van_id: Optional[str],
                       sim_now: Optional[datetime], zones: dict, van_zone: Optional[str] = None,
                       speed_factor: Optional[float] = None, label: Optional[str] = None) -> dict:
    """Contract-shaped traffic.raw event for a dashboard injection (raises ValueError on bad input)."""
    if kind not in INJECT_PRESETS:
        raise ValueError("kind must be jam, rain or breakdown")
    preset = INJECT_PRESETS[kind]
    sim_now = sim_now or datetime.now(timezone.utc)
    duration = preset["durationMin"]
    event = {
        "v": 1, "type": "traffic",
        "eventId": f"TRF-D{int(time.time()) % 100000}{next(_event_seq)}",
        "ts": iso(datetime.now(timezone.utc)), "simTs": iso(sim_now),
        "kind": kind, "zoneId": None, "label": None, "polygon": None, "vanId": None,
        "speedFactor": preset["speedFactor"] if speed_factor is None else speed_factor,
        "durationMin": duration,
        "until": iso(sim_now + timedelta(minutes=duration)),
        "source": "dashboard",
        "trace": [{"stage": "bridge", "ts_ms": now_ms()}],
    }
    if kind == "jam":
        zid = (zone_id or preset["zoneId"]).upper()
        if not _ZONE_ID.match(zid):
            raise ValueError("bad zoneId")
        spot = next((z for z in zones["hotspots"] if z["zoneId"] == zid), None)
        if spot is None:
            raise ValueError(f"unknown zoneId {zid}")
        event.update(zoneId=zid, label=spot["label"], polygon=spot["polygon"])
    elif kind == "rain":
        event.update(zoneId="CITY", label=label or "City-wide rain")
    else:
        vid = (van_id or preset["vanId"]).upper()
        if not _VAN_ID.match(vid):
            raise ValueError("bad vanId")
        event.update(vanId=vid, zoneId=van_zone or "FLEET", label=f"{vid} breakdown")
    return event


# ------------------------------------------------------------------- the app
class Bridge:
    """Owns the shared state, the bus consumer thread and the aiohttp application."""

    def __init__(self, bus: Any, cfg: Any = None) -> None:
        self.bus = bus
        self.cfg = cfg
        prefix = str(_cfg(cfg, "topic_prefix", "TOPIC_PREFIX", "vidhi"))
        self.group = f"{prefix}.bridge"
        self.inject_token = str(_cfg(cfg, "inject_token", "INJECT_TOKEN", "") or "")
        self.zones = zones_payload()
        self.state = BridgeState(meta={
            "hubId": "HSR-1",
            "simSpeed": _float(_cfg(cfg, "sim_speed", "SIM_SPEED", 4), 4.0),
            "vanCount": int(_float(_cfg(cfg, "van_count", "VAN_COUNT", 8), 8)),
            "scenario": str(_cfg(cfg, "scenario", "SCENARIO", "demo")),
            "injectProtected": bool(self.inject_token),
            "injectCooldownSec": INJECT_COOLDOWN_S,
            "bus": str(_cfg(cfg, "bus", "BUS", "kafka")),
        })
        self.clients: set = set()
        self._last_inject: dict[str, float] = {}
        self._stop = threading.Event()
        self._consumer: Optional[threading.Thread] = None

    # -- bus consumer (background thread) --------------------------------
    def start_consumer(self) -> None:
        self._consumer = threading.Thread(target=self._consume_loop, name="bridge-consumer", daemon=True)
        self._consumer.start()

    def _consume_loop(self) -> None:
        """Subscribe and feed BridgeState; on any bus error back off and resubscribe."""
        backoff = 1.0
        while not self._stop.is_set():
            sub = None
            try:
                sub = self.bus.subscribe(BRIDGE_TOPICS, group=self.group, from_beginning=False)
                if hasattr(sub, "poll"):
                    # lib.bus Subscription: poll with a timeout so stop() is honoured promptly
                    while not self._stop.is_set():
                        for topic, msg in sub.poll(500):
                            self.state.ingest(topic, msg)
                        backoff = 1.0
                else:  # plain iterator (e.g. bridge.fake_feed.MiniBus)
                    for topic, msg in sub:
                        self.state.ingest(topic, msg)
                        backoff = 1.0
                        if self._stop.is_set():
                            break
            except Exception as exc:  # broker down, auth error, ... keep serving the last snapshot
                log.error("bus consumer error (%s); retrying in %.0fs", type(exc).__name__, backoff)
                self._stop.wait(backoff)
                backoff = min(backoff * 2, 30.0)
            finally:
                close = getattr(sub, "close", None)
                if callable(close):
                    try:
                        close()
                    except Exception:
                        pass

    # -- aiohttp ------------------------------------------------------------
    def make_app(self) -> web.Application:
        app = web.Application(client_max_size=64 * 1024, middlewares=[_headers_middleware])
        app.router.add_get("/ws", self.ws_handler)
        app.router.add_get("/healthz", self.healthz)
        app.router.add_get("/api/zones", self.api_zones)
        app.router.add_get("/api/state", self.api_state)
        app.router.add_post("/api/inject", self.api_inject)
        app.router.add_get("/", self.static_handler)
        app.router.add_get("/{name}", self.static_handler)
        app.on_startup.append(self._on_startup)
        app.on_shutdown.append(self._on_shutdown)
        return app

    async def _on_startup(self, app: web.Application) -> None:
        app[_FLUSHER] = asyncio.get_running_loop().create_task(self._flush_loop())

    async def _on_shutdown(self, app: web.Application) -> None:
        self._stop.set()
        app[_FLUSHER].cancel()
        for ws in list(self.clients):
            await ws.close(code=1001, message=b"server shutdown")

    async def _flush_loop(self) -> None:
        while True:
            await asyncio.sleep(FLUSH_INTERVAL_S)
            try:
                items = self.state.drain()  # always drain so the buffer never grows
                if items and self.clients:
                    frame = json.dumps({"type": "batch", "items": items}, default=str, separators=(",", ":"))
                    await asyncio.gather(*(self._send(ws, frame) for ws in list(self.clients)))
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("flush failed")

    async def _send(self, ws: web.WebSocketResponse, frame: str) -> None:
        try:
            await asyncio.wait_for(ws.send_str(frame), SEND_TIMEOUT_S)
        except Exception:
            self.clients.discard(ws)
            try:
                await ws.close()
            except Exception:
                pass

    async def ws_handler(self, request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse(heartbeat=20, max_msg_size=4096)
        await ws.prepare(request)
        try:
            await ws.send_str(json.dumps(self.state.snapshot(), default=str, separators=(",", ":")))
        except Exception:
            return ws
        self.clients.add(ws)
        log.info("dashboard connected (%d open)", len(self.clients))
        try:
            async for msg in ws:  # clients only listen; read to process pings/close
                if msg.type == WSMsgType.TEXT and msg.data == "snapshot":
                    await ws.send_str(json.dumps(self.state.snapshot(), default=str))
                elif msg.type == WSMsgType.ERROR:
                    break
        finally:
            self.clients.discard(ws)
            log.info("dashboard disconnected (%d open)", len(self.clients))
        return ws

    async def healthz(self, request: web.Request) -> web.Response:
        body = self.state.health()
        body["clients"] = len(self.clients)
        return web.json_response(body)

    async def api_zones(self, request: web.Request) -> web.Response:
        return web.json_response(self.zones)

    async def api_inject(self, request: web.Request) -> web.Response:
        if self.inject_token:
            supplied = request.headers.get("X-Inject-Token", "")
            if not hmac.compare_digest(supplied.encode(), self.inject_token.encode()):
                return web.json_response({"ok": False, "error": "unauthorized"}, status=401)
        try:
            body = await request.json()
            if not isinstance(body, dict):
                raise ValueError
        except Exception:
            return web.json_response({"ok": False, "error": "expected a JSON object"}, status=400)
        kind = body.get("kind")
        if kind not in INJECT_PRESETS:
            return web.json_response({"ok": False, "error": "kind must be jam, rain or breakdown"}, status=400)

        now = time.monotonic()
        wait = INJECT_COOLDOWN_S - (now - self._last_inject.get(kind, -1e9))
        if wait > 0:
            return web.json_response({"ok": False, "error": "cooldown", "retryAfterSec": math.ceil(wait)},
                                     status=429, headers={"Retry-After": str(math.ceil(wait))})
        zone_id = body.get("zoneId") if isinstance(body.get("zoneId"), str) else None
        van_id = body.get("vanId") if isinstance(body.get("vanId"), str) else None
        if van_id and van_id.lower() == "auto":
            van_id = None
        # Pick a target that will visibly matter right now (and say so in `note`).
        ctx = self.state.inject_context()
        note, speed, label = None, None, None
        if kind == "breakdown" and van_id is None:
            van_id, note = choose_breakdown_van(INJECT_PRESETS["breakdown"]["vanId"],
                                                ctx["stops"], ctx["broken"])
        elif kind == "jam":
            zone_id, note = choose_jam_zone((zone_id or INJECT_PRESETS["jam"]["zoneId"]).upper(),
                                            self.zones["hotspots"], ctx["jammed"])
        elif kind == "rain" and ctx["rain"]:
            speed, label = DOWNPOUR_FACTOR, "Downpour (city-wide)"
            note = f"rain was already falling, so it got heavier (×{DOWNPOUR_FACTOR:g})"
        try:
            van_zone = self.state.van_zone(van_id.upper()) if kind == "breakdown" and van_id else None
            event = build_inject_event(kind, zone_id, van_id, self.state.latest_sim_ts(), self.zones,
                                       van_zone, speed_factor=speed, label=label)
        except ValueError as exc:
            return web.json_response({"ok": False, "error": str(exc)}, status=400)

        key = event["vanId"] if kind == "breakdown" else event["zoneId"]
        try:
            await asyncio.get_running_loop().run_in_executor(None, self.bus.publish, "traffic.raw", key, event)
        except Exception as exc:
            log.error("inject publish failed (%s)", type(exc).__name__)
            return web.json_response({"ok": False, "error": "publish failed"}, status=502)
        self._last_inject[kind] = now
        log.info("injected %s %s (%s)%s", kind, event["eventId"], key, f": {note}" if note else "")
        return web.json_response({"ok": True, "event": event, "note": note,
                                  "cooldownSec": INJECT_COOLDOWN_S})

    async def api_state(self, request: web.Request) -> web.Response:
        """Full JSON snapshot (same shape as the first /ws frame) for judges / debugging."""
        body = self.state.snapshot()
        body["health"] = self.state.health()
        body["health"]["clients"] = len(self.clients)
        return web.Response(text=json.dumps(body, default=str), content_type="application/json",
                            headers={"Cache-Control": "no-store"})

    async def static_handler(self, request: web.Request) -> web.StreamResponse:
        name = request.match_info.get("name", "index.html")
        if not _STATIC_NAME.match(name):
            raise web.HTTPNotFound()
        path = DASHBOARD_DIR / name
        if not path.is_file():
            raise web.HTTPNotFound()
        return web.FileResponse(path, headers={"Cache-Control": "no-cache"})


@web.middleware
async def _headers_middleware(request: web.Request, handler: Any) -> web.StreamResponse:
    resp = await handler(request)
    resp.headers.setdefault("X-Content-Type-Options", "nosniff")
    resp.headers.setdefault("Referrer-Policy", "no-referrer")
    return resp


def _float(value: Any, default: float) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


# ------------------------------------------------------------ entry points
class BridgeHandle:
    """Returned by start_bridge(); lets dev_all.py inspect and stop the embedded bridge."""

    def __init__(self, bridge: Bridge, port: int) -> None:
        self.bridge = bridge
        self.port = port
        self.thread: Optional[threading.Thread] = None
        self.loop: Optional[asyncio.AbstractEventLoop] = None
        self.ready = threading.Event()
        self.error: Optional[BaseException] = None
        self._runner: Optional[web.AppRunner] = None

    def stop(self, timeout: float = 5.0) -> None:
        if self.loop and self._runner:
            fut = asyncio.run_coroutine_threadsafe(self._runner.cleanup(), self.loop)
            try:
                fut.result(timeout)
            except Exception:
                pass
            self.loop.call_soon_threadsafe(self.loop.stop)
        if self.thread:
            self.thread.join(timeout)


def start_bridge(bus: Any, cfg: Any = None, port: Optional[int] = None, host: str = "0.0.0.0") -> BridgeHandle:
    """Start the bridge in its own daemon thread + event loop (for scripts/dev_all.py).

    Subscribes to the bridge topics on ``bus`` immediately, so start it before the
    producers to see everything from the first message. Blocks until the HTTP
    server is listening (or raises if it failed to bind).
    """
    port = int(port or _cfg(cfg, "bridge_port", "BRIDGE_PORT", 0) or os.environ.get("PORT") or 8080)
    bridge = Bridge(bus, cfg)
    handle = BridgeHandle(bridge, port)

    def _run() -> None:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        handle.loop = loop
        try:
            runner = web.AppRunner(bridge.make_app(), access_log=None)
            loop.run_until_complete(runner.setup())
            loop.run_until_complete(web.TCPSite(runner, host, port).start())
            handle._runner = runner
        except BaseException as exc:  # e.g. port in use
            handle.error = exc
            handle.ready.set()
            return
        handle.ready.set()
        loop.run_forever()
        loop.close()

    bridge.start_consumer()
    handle.thread = threading.Thread(target=_run, name="bridge-http", daemon=True)
    handle.thread.start()
    handle.ready.wait(10)
    if handle.error:
        raise RuntimeError(f"bridge failed to start on port {port}: {handle.error}")
    log.info("bridge listening on http://localhost:%d", port)
    return handle


def main() -> None:
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO").upper(),
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = load_config()
    bus = make_bus(cfg)
    port = int(_cfg(cfg, "bridge_port", "BRIDGE_PORT", 0) or os.environ.get("PORT") or 8080)
    bridge = Bridge(bus, cfg)
    bridge.start_consumer()
    log.info("bridge on http://0.0.0.0:%d (topics: %s)", port, ", ".join(BRIDGE_TOPICS))
    web.run_app(bridge.make_app(), host="0.0.0.0", port=port, access_log=None, print=None)


if __name__ == "__main__":
    main()
