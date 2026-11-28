# Dabba

**A live dispatch copilot for a quick-commerce dark store. It re-plans van routes the moment traffic turns, flags orders that are about to miss their promise, and shows how many it saved compared with a naive dispatcher.**

Built for Configure 2026 (Condense x Bosch mobility hackathon) by team Vidhi. Every van ping, order and traffic disruption flows through a Condense pipeline.

![Dabba architecture](docs/architecture.svg)

---

## Judge in 60 seconds

| What | Where |
|---|---|
| Live dashboard | `<DASHBOARD_URL>` |
| Condense pipeline | `<CONDENSE_PIPELINE_URL>` (workspace access: `<CONDENSE_ACCESS_NOTE>`) |
| Demo video (5 min) | `<VIDEO_URL>` |
| Replay it locally (no Kafka, one process) | `pip install -r requirements-bridge.txt && python -m scripts.dev_all`, then open http://127.0.0.1:8080 |

What to look for on the dashboard, in this order:

1. **Late deliveries prevented** (top-right tile). Orders Dabba delivered on time that the naive dispatcher, given the same orders and traffic, delivered late or is running late on. Under it, both arms show "late + at risk".
2. Press **Silk Board jam**. The junction turns red on the map. Within a couple of seconds the alerts feed flags the orders whose routes cross it. Then the decisions feed shows the move in plain words, in the form *"Moved ORD-… (Madiwala) VAN-a→VAN-b: Silk Board jam (×0.3) adds N min; VAN-b detour +M min, keeps K min slack (risk 82%→18%, arrives N min sooner)"*. After that comes a `breach_avoided` alert.
3. **Pipeline** panel (bottom-right). This is the hop-by-hop latency of the latest decision through the stages it touched, for example gen → fleetstate → dispatcher → bridge.
4. **Dabba vs naive dispatch** chart. On-time % for both arms over time, with kilometres driven underneath.

---

## The problem

A dark store in HSR Layout, Bengaluru promises groceries in 20–30 minutes. One dispatcher watches 8 vans and a stream of orders on screen. Between the store and half its customers sits Silk Board junction, one of the most congested in the city. When the junction locks up, rain arrives or a van breaks down, the plan made ten minutes ago is wrong. The dispatcher usually finds out when a customer calls.

Dabba is for that dispatcher. It does three things continuously:

- **Assigns** each new order to the van and stop position where it costs least, counting the risk of being late as well as distance.
- **Re-plans** when the world changes. It moves an order to a van that can go around a jam, re-sequences stops, and spreads a broken-down van's stops across the rest of the fleet. Each change comes with a one-line reason the dispatcher can read and overrule.
- **Warns early**. It predicts each open order's chance of missing its promise from the van's live position and the current traffic. It raises an alert before the breach, and again when a re-plan pulls the order back to safety.

It then scores itself honestly. A naive dispatcher (nearest van, first come first served, never re-plans) runs in the same process. It gets the same orders, the same traffic events and the same travel model, and the dashboard shows both on-time rates side by side.

## What happens in the demo

The generator plays a scripted, seeded scenario that loops every 12 wall minutes. On top of it, Poisson order arrivals follow a demand curve that opens each loop at its peak, so the fleet is under pressure from the first minute. Arrival times depend only on `SEED`, not on how ticks happen to fall, so the same seed replays the same orders at the same sim times. Demo promise windows are quick-commerce tight (see [The data generator](#the-data-generator)). Sim time runs at `SIM_SPEED=4` (1 sim minute = 15 wall seconds) and starts at 18:00 IST, the evening peak.

| Sim T+ (min) | Wall time | Event | What Dabba does |
|---|---|---|---|
| 0 | 0:00 | 8 vans part-way back from earlier runs, 12 warm-start orders already close to their promise | Assigns all 12 by cheapest insertion |
| 3 | 0:45 | Tight express order to Koramangala 5th Block (22-min promise) | Assigns it to the van that keeps it safe and explains why it beat the runner-up |
| 4.5 | 1:08 | Two express orders behind Silk Board (BTM Layout 1st Stage, Madiwala; 25-min promise) | Assigns them; their legs from the HSR side cross the junction |
| 6 | 1:30 | Silk Board jam, speed ×0.3 for 15 min | First re-emits every plan with traffic-aware ETAs. slaguard raises critical alerts. 1.5 s later the local search moves the threatened orders to vans that avoid the junction, and slaguard follows with `breach_avoided` |
| 12 | 3:00 | VAN-04 breaks down for 20 min | Moves each of VAN-04's stops to another van when that beats waiting out the breakdown; each move is its own explained decision |
| 18 | 4:30 | City-wide rain, ×0.7 for 12 min | Fresh ETAs everywhere, re-plan where it pays |

The three dashboard buttons inject the same kinds of event at any time:

- **Jam**: Silk Board ×0.3 for 12 min. If Silk Board is already jammed, the next free junction is jammed instead.
- **Rain**: ×0.7 for 12 min. If it is already raining, a ×0.55 downpour.
- **Van breakdown**: 20 min, on VAN-04 if it has open stops, otherwise on the busiest running van.

The bridge picks a target that will matter right now, and the `note` in its response (shown as a toast) says what it chose. Each kind has a 20-second cooldown. Injects go through `POST /api/inject` to `vidhi.traffic.raw`, so they take the same path through Condense as scenario events. See [Bridge HTTP API](#bridge-http-api).

**Everything in the demo is simulated**: vans, GPS, orders, traffic and weather. See [Limitations](#honest-limitations).

---

## Architecture

The diagram above is [docs/architecture.svg](docs/architecture.svg). One Docker image holds every role. The `ROLE` environment variable picks the app at start-up (`python -m apps.main`).

The `Dockerfile` is `python:3.11-slim` with no `pip install` step. Its dependencies, `kafka-python` and (for the bridge) `aiohttp` with its own dependencies, are vendored unmodified in `vendor/` from the official Linux wheels, and the image sets `PYTHONPATH=/app/vendor`. This is because the Condense builder could not reliably reach PyPI. For local runs, install it normally from `requirements.txt` or `requirements-bridge.txt`.

### Condense pipeline blocks

Two Condense custom applications are built from this repo: **dabbagen** (published as a Custom Input Connector) and **dabbacore** (published as a Custom Transform, currently v1.0.1).

| Block on the Condense canvas | Condense type | Application / config | Reads | Writes |
|---|---|---|---|---|
| **dabbagen** | Custom Input Connector | `dabbagen`, `ROLE=gen` | `traffic.raw`, `dispatch.plan` | `gps.raw`, `orders.raw`, `traffic.raw` |
| **fleetstate** | Custom Transform | `dabbacore`, `ROLE=fleetstate` | `gps.raw`, `traffic.raw` | `fleet.state` |
| **dispatcher** | Custom Transform | `dabbacore`, `ROLE=dispatcher` | `orders.raw`, `traffic.raw`, `fleet.state` | `dispatch.plan`, `kpi.compare` |
| **slaguard** | Custom Transform | `dabbacore`, `ROLE=slaguard` | `fleet.state`, `dispatch.plan`, `traffic.raw`, `orders.raw` | `alerts.raw` |
| **alertrouter** | Custom Transform | `dabbacore`, `ROLE=alertrouter` | `alerts.raw` | `alerts.critical` (severity `critical`), `alerts.info` (everything else) |

`dabbacore` is deployed four times with a different `ROLE`. Each role has its topic lists built in, so a block needs only `ROLE`, `TOPIC_PREFIX` and the Kafka connection variables (see [Running on Condense](#running-on-condense)). Condense's no-code Split utility can replace alertrouter with the same rule (`severity == "critical"`).

The **bridge** (`ROLE=bridge` or `python -m bridge.server`) is a sixth deployment of `dabbacore` (v1.0.2, with Condense's "Expose HTTPs Server" on port 8080), which gives the dashboard its public URL. It can also run anywhere else with Python. It consumes the output topics over SASL, serves the dashboard, and publishes dashboard injects back to `traffic.raw`. The loop is closed: the generator's vans follow the latest `dispatch.plan` for them, so every decision changes what the next GPS ping says.

Step-by-step deployment: [docs/condense-setup.md](docs/condense-setup.md).

### Topics

All topics have 1 partition and a delete cleanup policy. Names carry the team ACL prefix (`TOPIC_PREFIX=vidhi`). Apps use short names internally and the bus adds the prefix.

| Topic | Key | Producer | Consumers |
|---|---|---|---|
| `vidhi.gps.raw` | vanId | gen | fleetstate |
| `vidhi.orders.raw` | orderId | gen (new orders and `delivered` events) | dispatcher, slaguard |
| `vidhi.traffic.raw` | zoneId (vanId for breakdowns) | gen, bridge (injects) | gen, fleetstate, dispatcher, slaguard, bridge |
| `vidhi.fleet.state` | vanId | fleetstate | dispatcher, slaguard, bridge |
| `vidhi.dispatch.plan` | vanId | dispatcher | gen (closed loop), slaguard, bridge |
| `vidhi.kpi.compare` | hubId | dispatcher | bridge |
| `vidhi.alerts.raw` | alertId | slaguard | alertrouter, bridge |
| `vidhi.alerts.critical` | alertId | alertrouter | bridge |
| `vidhi.alerts.info` | alertId | alertrouter | bridge |

Nine topics are used; the tenth allowed slot is spare. The bridge reads all three alert topics and de-duplicates by `alertId`, so the dashboard keeps working if the alert-routing stage is down.

### Message schemas (summary)

Every message is UTF-8 JSON with `"v":1`, `ts` (wall time, ISO-8601 UTC), `simTs` (sim time) and `trace`. `trace` is a list of `{"stage","ts_ms"}` hops that each stage copies and appends to. The dashboard's pipeline waterfall is drawn from it. The full field lists are in [CONTRACT.md](CONTRACT.md).

| Topic | Main fields |
|---|---|
| gps.raw | `vanId, lat, lon, speedKmh, headingDeg, status (driving/at_stop/idle/breakdown), nextOrderId, loadItems, seq` |
| orders.raw | `type:"order", orderId, hubId, drop{lat,lon,area}, items, priority (express/standard), promiseBy, serviceMin`. Also `type:"delivered"` with `orderId, vanId, promiseBy, onTime, lateMin` |
| traffic.raw | `eventId, kind (jam/rain/breakdown/clear), zoneId, label, polygon, vanId, speedFactor, durationMin, until, source (scenario/dashboard)` |
| fleet.state | `vanId, lat, lon, speedKmh, emaSpeedKmh, status, zoneId, trafficFactor, activeEvents, lastSeq, pipelineLatencyMs, stale` |
| dispatch.plan | `vanId, planVersion, reason, stops[{orderId, seq, eta, promiseBy, slackMin, riskPct, priority}], routeKm, naiveStops, naivePos, available, decision{action, orderId, fromVan, toVan, deltaMin, costDeltaMin, riskBefore, riskAfter, explain}` |
| alerts.* | `alertId, severity (critical/warning/info), kind (sla_risk/breach_avoided/late_delivered/breakdown/stalled), vanId, orderId, area, riskPct, predictedLateMin, message` |
| kpi.compare | `dabba{onTimePct, delivered, late, activeOrders, predictedLate, avgSlackMin, km}, naive{onTimePct, delivered, late, activeOrders, predictedLate, km}, breachesAvoided, avoidedOrders, eventsPerSec, p50LatencyMs, caption` |

Notes on the less obvious fields:

- **`decision`** is `null` on plain ETA refreshes. Each decision travels in its own `dispatch.plan` message, so two orders moved onto the same van in one re-plan arrive as two messages with one decision each.
  - For `move` and `resequence`, `deltaMin` is the change in that order's predicted arrival in minutes (negative means it now arrives sooner), and `costDeltaMin` is the change in the planner's cost (travel minutes plus lateness and risk penalties).
  - For `assign`, `deltaMin` is the detour in minutes, `riskBefore` is the order's risk on the runner-up van, and there is no `costDeltaMin`.
- **`predictedLate`** (both arms) counts open orders whose traffic-aware ETA is already past the promise. Dabba also counts orders that have no van yet. The dashboard shows it as "at risk" next to each arm's late count.

---

## How it thinks

The generator, the dispatcher and the naive shadow share one travel model (`lib/travel.py`). That is what makes the comparison fair.

### Travel time (`lib/travel.py`)

```
legMin = Σ over sub-segments (≤ 0.5 km)  pieceKm × 1.25 / (baseSpeed × trafficFactor) × 60
```

- `km` is haversine distance. The factor 1.25 converts straight-line distance to road distance.
- `baseSpeed` is taken at each sub-segment's midpoint: 16 km/h on arterials (ORR, Hosur Rd, Sarjapur Rd, Inner Ring Rd, the hotspots) and 20 km/h on interior roads. At night (22:00–06:00 IST) it is 30 km/h everywhere.
- `trafficFactor` is the minimum `speedFactor` over the active jam and rain events covering the point. Rain is city-wide ×0.7. The floor is 0.05, so a jam never stops time.
- Evaluating each sub-segment separately means a leg that only clips a jam polygon is slowed for that part alone. Vans move in straight lines at `roadSpeed / 1.25`, so movement matches the planned ETAs.

### ETA walk and breach risk (`lib/eta.py`)

From the van's live position, the stops are walked in order. Each leg is evaluated at its own departure time, so a jam that ends mid-route only slows the legs driven while it is active.

```
ETA_k   = now + startDelay + Σ_{i≤k} leg_i + Σ_{i<k} service_i
σ_k     = max(0.5, (0.6·√(Σ_{i≤k} leg_i) + 0.8·k) × (1.3 if the path so far touches an active event))
risk_k  = Φ((ETA_k − promise_k) / σ_k)          (minutes; Φ = standard normal CDF via math.erf)
```

`startDelay` is the remaining dwell or breakdown time. Uncertainty grows with driving time and with the number of stops ahead, and it widens when the route crosses a disruption.

### Insertion cost (`lib/insertion.py`)

```
routeCost = routeMin + 3·Σ lateMin + 4·Σ (risk × w)        w = 2 express, 1 standard; risk in 0..1
Δ         = routeCost(with order) − routeCost(without) + 0.5·max(0, loadAfter − meanLoadAfter)
```

A new order is tried at every feasible position on every van, and the smallest Δ wins. A position is feasible when the van is not broken down, the position comes after the van's locked prefix, and `load + items ≤ 20`. The first stop locks once the van is within 0.5 km of it. The decision text compares the winner with the runner-up van.

### Re-planning (`lib/localsearch.py`, `apps/dispatcher.py`)

The local search has a time budget of 150 ms.

1. **Relocate.** Stops with risk ≥ 50% are taken riskiest first. Each is removed and cheapest-inserted on another available van.
2. **2-opt.** First-improvement reversal of the unlocked part of each van's route.

A change is accepted only if the fleet cost (sum of `routeCost`) drops by at least **1.5 minutes**, so a re-plan is never worse than the plan it replaces. Guard rails stop the plan from thrashing:

- An order whose van is within 0.5 km of it is never moved.
- Each order can be moved at most once per **5 sim-minutes**.
- Risk-triggered re-plans run at most once per **20 sim-seconds**.

Triggers:

| Trigger | What runs |
|---|---|
| New order | Cheapest insertion |
| Order delivered | Order dropped, outcome scored, van re-emitted |
| Jam / rain starts or ends | Phase 1: every plan re-emitted with traffic-aware ETAs (so the threat is visible). Phase 2, 1.5 s wall later: local search, changed vans re-emitted |
| Breakdown | Each stop of the broken van is cheapest-inserted on another van, but only if that costs at least 0.5 min less than keeping it on the broken van until it is back on the road |
| Any unlocked stop at risk ≥ 70% | Local search (rate-limited as above) |
| Every 30 sim-seconds | Local search, then a full re-emit of all plans |

### SLA guard (`apps/slaguard.py`)

slaguard does not trust the dispatcher's numbers. It recomputes risk itself from the latest plan, the van's live position and the active traffic, using the same ETA walk. Each order has a small state machine with hysteresis:

- **warning** when risk ≥ 40%; **critical** when risk ≥ 70%.
- A critical order steps down to warning silently below 60%, and clears below 30%.
- Clearing emits **`breach_avoided`** (info) if the order had been critical and its plan has changed since.
- Other alerts: `late_delivered` (warning), `breakdown` (critical) and `stalled` (warning: driving but below 2 km/h for 3 sim-minutes).
- The same (order, kind, severity) is not repeated within 3 sim-minutes.

### The naive counterfactual, and why it is fair

`NaiveFleet` inside the dispatcher is a virtual fleet of the same 8 vans:

- It starts where the real vans first reported.
- It receives every order and every traffic event the dispatcher receives.
- It assigns each order to the **nearest van by current position**, skipping broken-down or full vans. Exact ties go to the shorter queue.
- It **appends to the end of the queue**, never re-sequences and never reassigns.
- It plans as if roads were free. It still drives with the real travel model, so jams, rain and breakdowns slow it exactly as they slow Dabba's vans. Dwell times are the same.

Both arms score an order as on time when its delivery *completes* by `promiseBy`, in sim time. Breaches avoided counts orders Dabba delivered on time that the naive arm delivered late or currently predicts late.

What makes it fair is that the inputs, travel physics, service times, capacity and scoring rule are all identical. Only the dispatch policy differs. One asymmetry works against Dabba: its real vans (in gen) get ±10% seeded speed noise per leg, and the naive shadow drives without noise. The baseline is deliberately simple. It stands for "send the nearest rider, first come first served", which is how many small hubs dispatch by hand today.

---

## Configuration

Parsed in `lib/config.py`. A malformed value falls back to its default with a warning, and secret values are never logged. Never commit credentials: `.env` is git-ignored and `.env.example` lists names only.

| Variable | Default | Notes |
|---|---|---|
| `ROLE` | (none) | `gen`, `fleetstate`, `dispatcher`, `slaguard`, `alertrouter`, `echo`, `bridge` |
| `BUS` | `kafka` | `kafka` or `memory` (`scripts.dev_all` forces `memory`) |
| `TOPIC_PREFIX` | `vidhi` | Topic = `${TOPIC_PREFIX}.${name}`; consumer groups get the same prefix |
| `KAFKA_BROKERS` | (none) | Comma list `host:port` |
| `KAFKA_SECURITY_PROTOCOL` | `SASL_SSL` | `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL` |
| `KAFKA_SASL_MECHANISM` | `SCRAM-SHA-512` | `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` |
| `KAFKA_USERNAME` / `KAFKA_PASSWORD` | (none) | Entered in the Condense / hosting UI only |
| `KAFKA_SSL_CHECK_HOSTNAME` | `true` | |
| `KAFKA_SSL_CAFILE` | (none) | Optional CA bundle path |
| `KAFKA_GROUP_ID` | `${TOPIC_PREFIX}.${ROLE}` | Always forced to start with the prefix |
| `IN_TOPICS` / `OUT_TOPICS` | role defaults | Comma lists of short names, e.g. `gps.raw,traffic.raw` |
| `SEED` | `42` | Seeds orders, noise and the random scenario |
| `SIM_SPEED` | `4` | Sim seconds per wall second |
| `VAN_COUNT` | `8` | |
| `ORDER_RATE_PER_MIN` | `1.5` | Peak sim-time order rate, scaled by the demand curve |
| `SCENARIO` | `demo` | `demo` (scripted loop) or `random` (seeded random events) |
| `SCENARIO_LOOP_MIN` | `12` | Wall minutes per demo loop |
| `TICK_MS` | `1000` | App timer tick |
| `LOG_LEVEL` | `INFO` | |
| `BRIDGE_PORT` | `8080` | Bridge only; falls back to `PORT` (set by most hosts) |
| `INJECT_TOKEN` | (empty = open) | If set, `/api/inject` requires header `X-Inject-Token` (the dashboard asks for it once) |
| `RESYNC_ON_START` | `false` | Dispatcher only: rebuild open orders from `orders.raw` + `dispatch.plan` after a restart (best effort) |
| `DEV_ALL_HOST` | `127.0.0.1` | `scripts.dev_all` only: bind address of the local bridge |

## The data generator

`apps/gen.py` is a simulated dark store. It runs as a Condense Custom Input Connector, and it is the only process that decides where vans physically are.

- **Geography** (`lib/zones.py`): hub HSR-1 at 12.9116, 77.6446. There are 30 named drop neighbourhoods (HSR sectors, Koramangala blocks, BTM, Madiwala, Bellandur and others), six congestion hotspots with polygons (Silk Board, Agara, Sony World, Ejipura, Bellandur ORR, Domlur) and the main arterials. Coordinates were hand-placed from public maps and are accurate to about 100–200 m.
- **Orders**: 12 warm-start orders (placed "a while ago", so they have less time left: in demo mode 12–22 minutes for express and 22–50 for standard), then Poisson arrivals at `ORDER_RATE_PER_MIN` scaled by a demand curve. In demo mode the curve opens each loop at the evening rush (1.0), eases to 0.4 mid-loop so the backlog drains, and ramps back up. In random mode it follows the time of day, with lunch and dinner peaks.
  - Arrivals are drawn in sim time on their own seeded random stream (exponential gaps, thinned by the demand curve). Arrival times and order contents depend only on `SEED`, not on wall-clock tick timing, so the scripted beats line up the same way on every run.
  - 20% of orders are express, with a 30-minute promise. Standard orders get 35–70 minutes in demo mode (quick-commerce windows) and 60–120 minutes in random mode. The scripted demo orders are tighter: 22 minutes for the T+3 Koramangala order and 25 minutes for the T+4.5 pair behind Silk Board.
  - An order has 1–3 items if express, 1–8 if standard, and 2–4 minutes of service.
  - New orders pause above 15 open orders per van. This is back-pressure in case nothing is delivering.
- **Vans**: one GPS ping per van per wall second. A van moves along straight segments at the shared travel-model speed with ±10% seeded noise and follows the latest `dispatch.plan` addressed to it. At each stop it dwells for `serviceMin`, then emits `delivered`. A van with no stops returns to the hub. A breakdown freezes the van.
- **Traffic**: the scripted timeline (above: Silk Board jam ×0.3 for 15 min, VAN-04 breakdown for 20 min, rain ×0.7 for 12 min), or seeded random jams, breakdowns and rain. When an event's `until` passes, gen publishes an explicit `clear`. Injected events are applied to van speeds as well.

## Bridge HTTP API

`bridge/server.py` (aiohttp) serves the dashboard and a small API:

| Endpoint | What it does |
|---|---|
| `GET /` | The dashboard (static files from `dashboard/`) |
| `GET /ws` | WebSocket. One `snapshot` frame on connect, then `batch` frames of deltas at most 10 times a second |
| `GET /api/state` | The same snapshot as JSON, plus a `health` block. Handy for checking the live state without a browser |
| `GET /api/zones` | Hub and hotspot polygons for the map |
| `GET /healthz` | `{"ok": true, "lastMsgAgeMs": ..., ...}` |
| `POST /api/inject` | Body `{"kind": "jam" \| "rain" \| "breakdown", "zoneId"?, "vanId"?}`. Publishes a `traffic.raw` event with `source: "dashboard"` |

How `/api/inject` picks a target when the obvious one would change nothing:

- **breakdown** without a `vanId` (or with `"auto"`): VAN-04 if it is running and has open stops, otherwise the running van with the most open stops.
- **jam** on a junction that is already jammed: the next hotspot that is not.
- **rain** while it is already raining: a ×0.55 downpour instead of ×0.7.

The response is `{"ok": true, "event": {...}, "note": ..., "cooldownSec": 20}`. `note` is a sentence saying what was substituted, or `null` if nothing was. Each kind has a 20-second cooldown; a request inside it gets HTTP 429 with `Retry-After`. If `INJECT_TOKEN` is set, requests must carry a matching `X-Inject-Token` header or get 401 (the dashboard asks for the token once per browser session). Request bodies are capped at 64 KB.

## Reproduce the demo

```bash
pip install -r requirements-bridge.txt     # or: pip install kafka-python aiohttp
python -m scripts.dev_all                  # open http://127.0.0.1:8080
```

`scripts/dev_all.py` runs gen, fleetstate, dispatcher, slaguard, alertrouter and the bridge in one process on an in-memory bus. Each app runs in its own thread, on the same code path as on Condense; only the bus differs. Every 10 s it prints a status line with events/s, open orders, on-time % for both arms, breaches avoided, moves, alerts and p50 latency. Stop it with Ctrl+C.

Here is a sample of what you should see. These are the last status lines of a 5-minute run on a laptop (seed 42), covering the first 19 sim-minutes:

```
[dev_all] sim=12:49 bus= 14.1 ev/s | open=26 | on-time dabba=100.0% (14d/0l) naive=100.0% (8d/0l) | breachesAvoided=3 moves=6 alerts=9 p50=3ms
```

The `sim=` clock is UTC; 12:49 UTC is 18:19 IST. Numbers move as the loop runs; the gap between the arms opens during the jam and breakdown, when orders are at risk.

Useful variations: `SIM_SPEED=8` for a faster story, `SCENARIO=random` for unscripted disruptions, `SEED=7` for a different day.

## Running on Condense

See **[docs/condense-setup.md](docs/condense-setup.md)**. In short, this is how it is deployed:

1. Create the 9 topics, all prefixed `vidhi.`.
2. Link this GitHub repo and create two applications from the same `Dockerfile`: `dabbagen`, published as a Custom Input Connector, and `dabbacore`, published as a Custom Transform (v1.0.1). The build needs no PyPI access because `kafka-python` is vendored.
3. Deploy `dabbagen` once with `ROLE=gen`.
4. Deploy `dabbacore` four times with `ROLE=fleetstate`, `dispatcher`, `slaguard` and `alertrouter`.
5. Deploy `dabbacore` (v1.0.2, HTTPS exposed on port 8080) a fifth time with `ROLE=bridge`. Its public HTTPS URL is the dashboard.

Each block gets these environment variables:

| Variable | Value |
|---|---|
| `ROLE` | the role, as above |
| `TOPIC_PREFIX` | `vidhi` (also the default) |
| `KAFKA_BROKERS` | bootstrap `host:port` from the hackathon portal |
| `KAFKA_SECURITY_PROTOCOL` | `SASL_SSL` |
| `KAFKA_SASL_MECHANISM` | `SCRAM-SHA-512` |
| `KAFKA_USERNAME` | team username |
| `KAFKA_PASSWORD` | team password, entered as a Password-type variable |

Everything else uses the defaults in [Configuration](#configuration). Kafka credentials are entered in the Condense UI (or the bridge host's secret settings) only.

## Tests

```bash
python -m pytest tests -q        # 63 tests at the time of writing, about 4 s
```

The tests cover:

- **Geometry and travel model**: monotonic in distance and traffic; night is faster.
- **Risk and ETAs**: normal CDF and ETA/risk sanity.
- **Insertion**: picks a nearby van, respects capacity, locked prefix and availability.
- **Local search**: never worse, including on randomised fleets; respects the move-cooldown hook.
- **Bus and app loop**: memory-bus fan-out and thread safety, run loop resilience.
- **Configuration**: prefixing and defaults.
- **Generator**: demo timeline and loop, Poisson orders, plan following, breakdown and jam effects, rebasing of a lagging clock.
- **fleetstate**: enrichment, heartbeat, out-of-order sequence numbers.
- **Dispatcher**: assignment with explanation, the jam → move path, breakdown relocation, on-time/late scoring, the naive fleet, breaches avoided, resync after restart.
- **slaguard**: critical → `breach_avoided`, the warning band, silent risk drops, late, breakdown and stalled alerts.
- **Robustness**: alertrouter and echo, and bad input never crashing any role.

## Honest limitations

- **Synthetic data.** Vans, GPS, orders, traffic and weather are all generated. The neighbourhood and junction coordinates are approximate.
- **Straight-line movement.** Vans move along straight segments. A 1.25 road factor and per-zone speeds stand in for a road network; there is no routing engine or map matching.
- **Compressed time.** `SIM_SPEED=4` makes a 48-minute sim loop play in 12 wall minutes. Sim time keeps running across loops and starts at 18:00 IST, so after about one wall hour the clock passes 22:00 and the faster night speeds apply. Restart gen for a fresh evening peak.
- **Shared-cluster latency.** The p50 latency on the in-memory bus is a few milliseconds. On the shared Condense kafka-sandbox it includes broker round-trips and other teams' load, and the dashboard shows the measured value as it is.
- **Single hub, single partition.** One dark store, 8 vans, one partition per topic. Stateful roles (dispatcher, slaguard) run as one instance each. `RESYNC_ON_START` restores the dispatcher's open orders after a restart, but that is best effort and not a replicated state store.
- **Simple models.** Risk is a normal approximation with hand-set σ coefficients, not a model learned from delivery history. The naive baseline is a simple policy, not a commercial dispatcher.

## Next steps

- Feed real telematics (the Condense device connectors) and a road-network travel model with live traffic speeds.
- Learn σ and per-zone speeds from delivery history instead of hand-set constants.
- Multiple hubs keyed by `hubId`, more partitions, and replicated dispatcher state.
- Customer ETA notifications driven from `dispatch.plan`, and a one-click "accept / reject" for the dispatcher on each move.

## Reused code, assets and licenses

All code in this repository was written for this project during the build window. Third-party pieces:

| Component | Use | License |
|---|---|---|
| [MapLibre GL JS](https://github.com/maplibre/maplibre-gl-js) 4.7.1 (unpkg CDN) | Dashboard map | BSD-3-Clause |
| [CARTO](https://carto.com/attributions) Dark Matter basemap style and tiles, map data © [OpenStreetMap](https://www.openstreetmap.org/copyright) contributors | Basemap | CARTO basemap terms; OSM data ODbL. Attribution shown on the map |
| Google Fonts: Inter, JetBrains Mono | Dashboard typography | SIL Open Font License 1.1 |
| [kafka-python](https://github.com/dpkp/kafka-python) 3.0.13 | Kafka client for every role and the bridge. An unmodified copy is vendored in `vendor/` for the Docker image | Apache-2.0 (license in `vendor/kafka_python-3.0.13.dist-info/`) |
| [aiohttp](https://github.com/aio-libs/aiohttp) | Bridge HTTP and WebSocket server | Apache-2.0 |
| pytest | Tests (dev only) | MIT |

## AI tools

AI assistance was used to build this project. What it was used for and how the output was checked is in [DISCLOSURES.md](DISCLOSURES.md).

## License

MIT. See [LICENSE](LICENSE).
