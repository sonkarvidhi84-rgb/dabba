# Dabba — build contract (source of truth for all builders)

Dabba is a real-time last-mile dispatch copilot for a Bengaluru dark-store dispatcher (hub HSR-1).
Every van ping, new order and traffic disruption flows through a Condense pipeline that assigns orders,
re-plans routes, predicts SLA breaches, and measures itself against a naive dispatcher running on the
same orders, same traffic and same travel model.

## Stack (fixed)
- Python 3.10+, ONLY dependency for pipeline apps: `kafka-python>=2.1` (pure Python; Condense builder has slow PyPI, keep deps minimal). Standard library for everything else (no numpy in apps).
- Bridge: `aiohttp` (+ kafka-python). Dashboard: static `index.html` + `app.js` + `styles.css`, MapLibre GL JS 4.7.1 from unpkg CDN, Carto dark-matter raster/vector style (no API key). No build step, no npm.
- Tests: pytest.

## Repo layout
```
dabba/
  Dockerfile                 python:3.11-slim; COPY . .; PYTHONPATH=/app/vendor (no pip step); CMD ["python","-m","apps.main"]
  requirements.txt           kafka-python>=2.1 (local installs; the image uses vendor/)
  requirements-bridge.txt    kafka-python + aiohttp (bridge / dev_all)
  vendor/                    unmodified kafka-python 3.0.13 (Apache-2.0), see Deviations
  apps/main.py               reads ROLE env -> runs apps.<role>.run(bus, cfg)
  apps/gen.py                ROLE=gen        (Condense Custom Input Connector)
  apps/fleetstate.py         ROLE=fleetstate (Condense Custom Transform)
  apps/dispatcher.py         ROLE=dispatcher (Condense Custom Transform)
  apps/slaguard.py           ROLE=slaguard   (Condense Custom Transform)
  apps/alertrouter.py        ROLE=alertrouter (Condense Custom Transform; alerts.raw -> alerts.critical / alerts.info)
  apps/echo.py               ROLE=echo       (smoke test: consume IN, add field, produce OUT)
  lib/config.py              env parsing -> Config dataclass; topic(name) -> f"{TOPIC_PREFIX}.{name}"
  lib/bus.py                 Bus interface + MemoryBus + KafkaBus (lib/kafka_bus.py)
  lib/kafka_bus.py           kafka-python producer/consumer from env (SASL/TLS switches, reconnect/retry)
  lib/geo.py                 haversine, manhattan-ish km, point-in-polygon, interpolate
  lib/zones.py               static Bengaluru zones (name, polygon, base speed), hotspots, hub, drop areas
  lib/travel.py              travel-time model (shared by gen, dispatcher, naive shadow)
  lib/eta.py                 route ETA walk + risk (normal CDF via math.erf)
  lib/insertion.py           cheapest feasible insertion
  lib/localsearch.py         2-opt per van + relocate at-risk orders, time-bounded
  lib/sim.py                 SimClock (SIM_SPEED), seeded RNG helpers
  lib/trace.py               add_hop(msg, stage) -> appends {"stage","ts_ms"} to msg["trace"]
  bridge/server.py           aiohttp: WS /ws, GET / (dashboard), POST /api/inject, GET /api/state, GET /api/zones, GET /healthz
  dashboard/index.html, app.js, styles.css
  scripts/dev_all.py         runs gen+fleetstate+dispatcher+slaguard+bridge in ONE process on MemoryBus
  tests/                     pytest
  docs/                      architecture.svg, condense-setup.md, demo-script.md
  README.md, LICENSE (MIT), DISCLOSURES.md
```
Packages `apps`, `lib`, `bridge`, `scripts` each have `__init__.py`. Run modules with `python -m` from repo root.

## Bus interface (lib/bus.py)
```python
class Bus:
    def publish(self, topic_name: str, key: str, value: dict) -> None   # topic_name is the SHORT name e.g. "gps.raw"; bus applies prefix
    def subscribe(self, topic_names: list[str], group: str, from_beginning: bool=False) -> Iterator[tuple[str, dict]]  # yields (short_topic_name, value)
    def poll(self, timeout_ms: int) -> list[tuple[str, dict]]  # optional non-blocking alternative used by apps with timers
```
Apps must be written as a class with `on_message(topic, msg)` and `on_tick(now_ms)` methods, driven by a common loop in `lib/bus.py: run_app(app, bus, in_topics, group, tick_ms)` that polls with timeout and calls on_tick at least every tick_ms. This lets dev_all.py drive all apps in threads on a MemoryBus (thread-safe queue fan-out per subscriber group) and lets Condense run each in its own container on KafkaBus.
Values are JSON (utf-8). Keys are strings. Malformed messages: log + skip (never crash).

## Environment contract (all apps)
| Var | Default | Notes |
|---|---|---|
| ROLE | — | gen, fleetstate, dispatcher, slaguard, echo |
| BUS | kafka | `kafka` or `memory` |
| TOPIC_PREFIX | vidhi | ACL prefix; topic = `${TOPIC_PREFIX}.${name}` |
| KAFKA_BROKERS | — | comma list host:port |
| KAFKA_SECURITY_PROTOCOL | SASL_SSL | PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL |
| KAFKA_SASL_MECHANISM | SCRAM-SHA-512 | PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 |
| KAFKA_USERNAME / KAFKA_PASSWORD | — | entered by the human in Condense/hosting UI only. NEVER logged. |
| KAFKA_SSL_CHECK_HOSTNAME | true | |
| KAFKA_GROUP_ID | `${TOPIC_PREFIX}.${ROLE}` | consumer groups must start with prefix |
| IN_TOPICS / OUT_TOPICS | role defaults | comma lists of SHORT names (documented for Condense topic fields) |
| SEED | 42 | |
| SIM_SPEED | 4 | sim seconds per wall second |
| VAN_COUNT | 8 | |
| ORDER_RATE_PER_MIN | 1.5 | sim-time orders per minute baseline |
| SCENARIO | demo | `demo` (scripted looping timeline) or `random` |
| SCENARIO_LOOP_MIN | 12 | wall minutes per demo loop |
| TICK_MS | 1000 | |
| LOG_LEVEL | INFO | |
| BRIDGE_PORT | 8080 | bridge only (also reads PORT if set) |
| INJECT_TOKEN | (empty = open) | bridge: required header X-Inject-Token for /api/inject if set |

## Topics (1 partition each; delete policy; 9 used, 1 spare)
| # | short name | key | producer | consumers |
|---|---|---|---|---|
| 1 | gps.raw | vanId | gen | fleetstate |
| 2 | orders.raw | orderId | gen | dispatcher |
| 3 | traffic.raw | zoneId | gen, bridge(inject) | fleetstate, dispatcher, gen(no: gen owns scenario; bridge injects also go to gen via traffic.raw so gen applies speed factor to vans) |
| 4 | fleet.state | vanId | fleetstate | dispatcher, slaguard, bridge |
| 5 | dispatch.plan | vanId | dispatcher | gen (vans follow plan: closed loop), slaguard, bridge |
| 6 | alerts.raw | alertId | slaguard | (Condense Split utility or bridge) |
| 7 | kpi.compare | hub | dispatcher | bridge |
| 8 | alerts.critical | alertId | Split utility / fallback | bridge |
| 9 | alerts.info | alertId | Split utility / fallback | bridge |
Bridge consumes 4,5,6,7,8,9 and dedups alerts by alertId. gen consumes traffic.raw + dispatch.plan.

## Message schemas (every message: "v":1, "ts" ISO-8601 UTC wall time, "simTs" ISO-8601 sim time, "trace": list of hops)
`trace` hop: `{"stage":"gen"|"fleetstate"|"dispatcher"|"slaguard"|"bridge", "ts_ms": <epoch ms wall>}`. Each stage copies the input trace and appends its own hop (lib/trace.py). Dashboard shows a waterfall of the latest decision's trace.

gps.raw
```json
{"v":1,"type":"gps","vanId":"VAN-03","ts":"...","simTs":"...","lat":12.9116,"lon":77.6389,"speedKmh":18.4,"headingDeg":92,"status":"driving|at_stop|idle|breakdown","nextOrderId":"ORD-1031","loadItems":7,"seq":18211,"trace":[...]}
```
orders.raw
```json
{"v":1,"type":"order","orderId":"ORD-1043","ts":"...","simTs":"...","hubId":"HSR-1","drop":{"lat":12.9352,"lon":77.6245,"area":"Koramangala 5th Block"},"items":4,"priority":"express|standard","promiseBy":"<simTs>","serviceMin":3,"trace":[...]}
```
Also `{"type":"delivered","orderId":...,"vanId":...,"simTs":...}` events on orders.raw emitted by gen when a van completes a stop (dispatcher uses them to drop the order from plans and count on-time vs late).
traffic.raw
```json
{"v":1,"type":"traffic","eventId":"TRF-77","ts":"...","simTs":"...","kind":"jam|rain|breakdown|clear","zoneId":"SILK_BOARD","label":"Silk Board junction","polygon":[[lon,lat],...]|null,"vanId":null,"speedFactor":0.3,"durationMin":12,"until":"<simTs>","source":"scenario|dashboard","trace":[...]}
```
rain: zoneId "CITY", polygon null, speedFactor 0.7 applies everywhere. breakdown: vanId set, van stops for durationMin. clear: ends eventId.
fleet.state
```json
{"v":1,"vanId":"VAN-03","ts":"...","simTs":"...","lat":..,"lon":..,"speedKmh":..,"emaSpeedKmh":..,"status":"driving|at_stop|idle|breakdown","zoneId":"HSR_S2","trafficFactor":0.3,"activeEvents":["TRF-77"],"lastSeq":18211,"pipelineLatencyMs":420,"trace":[...]}
```
dispatch.plan (one per van whenever its plan changes; also full re-emit every 30 s sim)
```json
{"v":1,"vanId":"VAN-03","ts":"...","simTs":"...","planVersion":57,"reason":"new_order|traffic|reassign|resequence|delivered|breakdown|periodic","stops":[{"orderId":"ORD-1031","seq":1,"lat":..,"lon":..,"area":"..","eta":"<simTs>","promiseBy":"<simTs>","slackMin":7.5,"riskPct":12,"priority":"express"}],"routeKm":9.4,
 "naiveStops":[{"orderId":..,"lat":..,"lon":..}],
 "decision":{"action":"assign|move|resequence","orderId":"ORD-1043","fromVan":"VAN-03","toVan":"VAN-06","deltaMin":-11.2,"riskBefore":82,"riskAfter":18,"explain":"Moved ORD-1043 VAN-03→VAN-06: Silk Board jam (×0.3) adds 14 min; VAN-06 detour +3.1 min, keeps 8 min slack"}|null,"trace":[...]}
```
alerts.raw / alerts.critical / alerts.info
```json
{"v":1,"alertId":"ALR-..","ts":"...","simTs":"...","severity":"critical|warning|info","kind":"sla_risk|breach_avoided|late_delivered|breakdown|stalled","vanId":"VAN-03","orderId":"ORD-1043","riskPct":82,"predictedLateMin":9,"message":"ORD-1043 (Koramangala 5th Block) 9 min late at current pace — 82% risk","source":"slaguard","trace":[...]}
```
kpi.compare (every 5 s wall)
```json
{"v":1,"ts":"...","simTs":"...","hubId":"HSR-1","dabba":{"onTimePct":96.2,"delivered":58,"late":2,"activeOrders":17,"avgSlackMin":9.1,"km":212.4},"naive":{"onTimePct":81.0,"delivered":55,"late":10,"km":238.9},"breachesAvoided":8,"avoidedOrders":["ORD-1043",...],"eventsPerSec":11.4,"p50LatencyMs":380,"caption":"Same orders · same traffic · same travel model · seed 42","trace":[...]}
```

## Algorithms (see lib/*)
- Travel: legMin = km(a,b)*1.25 / (baseSpeed(zone_of_midpoint, simHour) * trafficFactor(point, simNow)) * 60. baseSpeed: ORR/arterial 16 km/h, interior 20, night(22-06) 30. trafficFactor = min over active events covering point (rain city-wide 0.7). km = haversine.
- gen moves each van toward its next stop along straight segments at speed = baseSpeed*factor (+/-10% seeded noise), dwell serviceMin at stop then emits delivered. Vans with no stops idle at hub. Vans follow latest dispatch.plan for them.
- ETA walk from live position: ETA_k = now + Σ leg + Σ service. σ_k = 0.6*sqrt(Σ legMin) + 0.8*k (+30% if path touches an active event). risk_k = Φ((ETA_k − promise_k)/σ_k).
- Insertion cost = ΔrouteMin + 3*Σ lateness + 4*Σ risk*w(express 2, standard 1) + 0.5*loadImbalance; capacity 20 items/van.
- Replan triggers: traffic start/end, breakdown, any stop risk≥70%, 30 s sim timer. Local search ≤150 ms: 2-opt per van, relocate at-risk orders. Accept if cost drops ≥1.5 min. Cooldown: 1 move per order per 5 sim-min; never move an order whose van is within 0.5 km of it.
- Naive shadow (inside dispatcher): virtual fleet simulated with lib/travel.py from the SAME order + traffic stream: assign to nearest van by current position, FIFO append, never re-sequence, ignores traffic in planning (but traffic still slows its travel). Dabba fleet in the counterfactual also uses... the REAL Dabba fleet = gen vans following plans (same travel model in gen). Both arms count on-time vs late at delivery against promiseBy.
- slaguard: hysteresis per (orderId): emits sla_risk critical when risk crosses ≥70, warning 40–70, breach_avoided when a previously critical order drops <30 after a plan change, late_delivered when delivered after promise. breakdown alert on traffic kind breakdown. stalled: van status driving but speed<2 for 3 sim-min.
- Split fallback: bridge treats alerts.raw by severity if alerts.critical/info are empty.

## Demo scenario (SCENARIO=demo, loops every SCENARIO_LOOP_MIN wall minutes, fixed SEED)
Sim timeline from loop start (sim minutes, SIM_SPEED=4 → 1 sim min = 15 wall s):
- T+0 warm fleet: 8 vans, ~12 open orders already assigned.
- T+3 express order to Koramangala 5th Block (tight promise).
- T+6 Silk Board jam ×0.3 for 15 sim-min (polygon around 12.9177,77.6238).
- T+12 breakdown VAN-04 for 10 sim-min.
- T+18 rain city-wide ×0.7 for 12 sim-min.
- continuous Poisson orders at ORDER_RATE_PER_MIN with peak curve.
Promise windows: express 30 sim-min, standard 60–120 sim-min from order time.

## Security
Never print credentials. Never commit `.env`. `.env.example` lists names only.

## Role module convention
Every `apps/<role>.py` exposes:
```python
def build(cfg: lib.config.Config) -> tuple[app, list[str], list[str], int]:
    # returns (app, in_topics, out_topics, tick_ms); topics are SHORT names.
    # Honour overrides: in_topics = cfg.topics_in([...defaults]), out_topics = cfg.topics_out([...])
```
- `app` must have `on_message(topic: str, msg: dict)` and `on_tick(now_ms: int)` (`now_ms` = wall epoch ms; use a `lib.sim.SimClock` for sim time).
- Optional: `attach(bus)` (otherwise `apps.main` sets `app.bus = bus` before running), `on_start(now_ms)`, `on_stop()`.
- Publish with `self.bus.publish(short_topic, key, value_dict)`. Exceptions in handlers are caught and logged by `run_app`; still validate input and skip bad messages.
- `apps.main.run_role(cfg, bus=None, stop_event=None, from_beginning=False)` builds and runs one role; `scripts/dev_all.py` should call it in threads with `cfg.for_role(role)` and the shared `lib.bus.shared_memory_bus()` (or `make_bus(cfg)` with BUS=memory), setting the `threading.Event` to stop.
- `ROLE=bridge` in `apps.main` delegates to `bridge.server.main()` (so one image can run everything).

## Deviations
- Role modules expose `build(cfg)` (see "Role module convention") instead of `run(bus, cfg)`; `apps.main` still falls back to `run(bus, cfg)` if a module has no `build`.
- `Bus.subscribe()` returns a `Subscription` object (iterable, with `.poll(timeout_ms)` and `.close()`), so several apps can share one MemoryBus; `Bus.poll()` polls the bus's most recent subscription.
- `lib/travel.leg_minutes` evaluates the contract formula piecewise on <=0.5 km sub-segments (each with its own midpoint base speed and traffic factor), so legs that only clip a jam polygon are slowed for that part. Movers must use `travel.crow_speed_kmh()` (= road speed / 1.25) for straight-line progress so they match planned ETAs.
- Sim hour (night regime) is IST. Default sim start is 18:00 IST today; non-gen processes sync with `SimClock.observe(msg["simTs"])`.
- Optional extra env `KAFKA_SSL_CAFILE` (CA bundle path). Risk inside cost uses probability 0..1 (so `4*risk*w` is at most 8 min for express).
- `requirements.txt` holds only `kafka-python`; local bridge runs use `requirements-bridge.txt`. The Docker image vendors aiohttp too, so `ROLE=bridge` also runs on Condense (dabbacore v1.0.2 with HTTPS exposed on 8080).
- Build: the Condense builder cannot reliably reach PyPI, so `kafka-python` 3.0.13 and `aiohttp` (with its dependencies, Linux cp311 wheels) are vendored unmodified in `vendor/` and the Dockerfile has no pip step; it sets `PYTHONPATH=/app/vendor`. Local runs still install from `requirements.txt`.
- Deployment as built: two Condense custom applications from this repo. `dabbagen` is published as an Input Connector (`ROLE=gen`). `dabbacore` is published as a Transform (v1.0.1) and deployed four times with `ROLE=fleetstate`, `dispatcher`, `slaguard` and `alertrouter` (alertrouter is used instead of the Split utility). Block ENVs: `ROLE`, `TOPIC_PREFIX` (default `vidhi`), `KAFKA_BROKERS`, `KAFKA_SECURITY_PROTOCOL` (`SASL_SSL`), `KAFKA_SASL_MECHANISM` (`SCRAM-SHA-512`), `KAFKA_USERNAME`, `KAFKA_PASSWORD` (Password type); everything else uses defaults, including the role's built-in IN/OUT topics.
- Bridge WS protocol (not specified above): first frame `{"type":"snapshot","meta":{simSpeed,vanCount,injectCooldownSec,latestSimTs,lastMsgAgeMs,...},"fleet":[],"plans":[],"alerts":[],"kpi":{}|null,"kpiHistory":[{simTs,dabba,naive,dabbaKm,naiveKm}],"traffic":[],"decisions":[]}`, then `{"type":"batch","items":[{"type":"fleet"|"plan"|"alert"|"kpi"|"traffic"|"decision","data":...}]}` at most 10 Hz. `traffic` data is the full list of active events. `decision` data is `{id,vanId,planVersion,reason,ts,simTs,decision,fromSeq,toSeq,trace}` (deduped by decision content; trace ends with the bridge hop). Bridge adds `prevRiskPct` to breach_avoided alerts (peak earlier critical risk) and `_point` to kpi deltas.
- `POST /api/inject` breakdown events carry `zoneId` = the van's current zone from fleet.state (or `"FLEET"` if unknown) and are keyed by vanId; injected events carry a single `bridge` trace hop. Presets: jam ×0.3 / 12 min (default SILK_BOARD), rain ×0.7 / 12 min, breakdown 20 min. The bridge substitutes a target when the default would change nothing: breakdown without `vanId` (or `"auto"`) goes to VAN-04 if it is running with open stops, else the running van with the most open stops; a jam on an already-jammed hotspot goes to the next free hotspot; rain while raining becomes a ×0.55 downpour. The response is `{"ok":true,"event":{...},"note":<string or null>,"cooldownSec":20}`, where `note` says what was substituted.
- Bridge limits: 20 s cooldown per inject kind (HTTP 429 + `Retry-After`); with `INJECT_TOKEN` set, a missing or wrong `X-Inject-Token` gets 401 (constant-time compare); request bodies capped at 64 KB, WS client messages at 4 KB; a WS client slower than 2 s per frame is dropped.
- Bridge extra endpoints: `GET /api/state` returns the same snapshot as the first WS frame plus a `health` block; `GET /api/zones` returns the hub and hotspot polygons.
- gen: ORDER_RATE_PER_MIN is the *peak* rate; it is scaled by a demand curve (demo: 0.4-1.0, `0.7 + 0.3·cos(2π·phase)`, so each loop opens at the peak, dips mid-loop and ramps back up; random: time-of-day 0.15-1.0). Arrivals are generated by thinning in sim time on their own RNG stream (`make_rng(seed, "arrivals")`), so arrival times and order contents depend only on SEED, not on tick timing. New orders pause above 15 open orders per van (back-pressure if nothing delivers). The demo script repeats each loop; sim time is never reset, and the warm start (12 orders) happens only once.
- Demo promise windows (SCENARIO=demo only): express 30 min, standard 35-70 min (random mode keeps 60-120); warm-start orders have 12-22 min left (express) or 22-50 min (standard). The T+3 express order uses a 22-min promise, the T+4.5 pair 25 min.
- Demo breakdown: VAN-04 at T+12 lasts 20 sim-min (not 10), long enough that waiting it out breaks promises, so the relocation is visible.
- gen publishes `{"kind":"clear","reason":"expired"}` on traffic.raw when any event it knows (scenario or injected) reaches `until`, and re-bases injected events whose simTs/until are already past (lagging bridge clock) to start "now". Delivered events also carry `promiseBy`, `onTime`, `lateMin`, `priority`, `lat`, `lon`, `area`.
- fleet.state carries extra fields `headingDeg`, `zoneLabel`, `nextOrderId`, `loadItems`, `stale`, `heartbeat`. Emitted on change (status/zone/traffic/next order/load, or >=20 m moved) or as a 2 s heartbeat per van.
- dispatcher/slaguard: on-time = delivery *completed* (delivered event simTs) by promiseBy; gen's `onTime`/`lateMin` win when present. The naive shadow scores at the end of its dwell the same way.
- dispatch.plan extras: stops also carry `items`, `serviceMin`; plan carries `naivePos` ({lat,lon} of the naive van with the same index) and `available` (false while broken down). For `assign`, `riskBefore` = the order's risk on the runner-up van, `deltaMin` = detour minutes (no `costDeltaMin`). The broken van's own `breakdown` plan has `decision: null`; each relocated stop is a `move` decision on the receiving van's plan.
- Decision `deltaMin` for `move` / `resequence` is the change in the affected order's predicted arrival (minutes; negative = sooner), not the planning-cost change. The cost change (travel minutes + lateness and risk penalties) is carried separately as `costDeltaMin`. Breakdown moves set `deltaMin` to null if the order's ETA on the broken van is unknown.
- One `dispatch.plan` message per decision: when a re-plan produces several decisions for one van (e.g. two orders moved onto it), the van's plan is emitted once per decision, moves first, then resequences. Vans with no decision in a periodic re-emit get one plan with `decision: null`.
- kpi.compare extras: `dabba.predictedLate` and `naive.predictedLate` = open orders whose traffic-aware ETA (same `eta_walk` for both arms) is already past the promise; Dabba's count also includes orders not yet assigned to a van. `naive.activeOrders`. `breachesAvoided` counts orders delivered on time by Dabba that the naive shadow delivered late or currently predicts late. `p50LatencyMs` = wall ms from the first `gen` trace hop to the dispatcher (last 500 inputs).
- alerts extras: `area`; `breach_avoided` carries `riskBefore`/`riskAfter` (peak critical risk -> new risk). Severities: sla_risk critical/warning, breach_avoided info, late_delivered warning, breakdown critical, stalled warning.
- New `ROLE=alertrouter` (apps/alertrouter.py): alerts.raw -> alerts.critical (critical) / alerts.info (warning, info); fallback for the Condense Split utility.
- New optional env `RESYNC_ON_START` (dispatcher, default false): on start, read orders.raw + dispatch.plan from the beginning with a fresh group `${TOPIC_PREFIX}.dispatcher.resync.<ms>` (max 15 s), restore open orders and their last van. Best effort.
- Integration (scripts/dev_all.py): before any role thread starts, every consumer group is registered on the shared MemoryBus, so gen's warm start is not lost. The bridge binds 127.0.0.1 unless `DEV_ALL_HOST` is set. It prints a status line every 10 s.
- Demo script adds T+4.5: two express orders (25-min promise) to BTM Layout 1st Stage and Madiwala. Their legs from the HSR side cross the Silk Board polygon, so the T+6 jam visibly threatens them (critical alert, then move, then breach_avoided).
- Traffic re-plan has two phases. The first dispatcher tick after a jam, rain or clear re-emits every plan with traffic-aware ETAs (reason `traffic`, decision null). Local search runs 1.5 s wall later (reason `reassign`/`resequence`, changed vans only). This way slaguard and the dashboard see the threat before the fix.
- `TrafficState.apply`: a `clear` that names an eventId only ends that id. The zone/van fallback applies only to id-less clears, so an expired scenario rain no longer wipes a dashboard rain; the bridge follows the same rule. An event whose `simTs` is ahead of the receiver's clock starts at the receiver's "now".
- Dispatcher holds incoming orders for up to 3 s wall until every van has reported fleet.state. Naive shadow vans start where the real vans first reported, and exact nearest-van ties go to the shorter queue.
