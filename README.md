# Dabba

Real-time last-mile dispatch copilot for a Bengaluru dark store (hub HSR-1).
Every van ping, new order and traffic disruption flows through a Condense pipeline
that assigns orders, re-plans routes around jams and breakdowns, predicts SLA
breaches, and measures itself against a naive dispatcher that gets the same
orders, the same traffic and the same travel model.

> Draft. The architecture diagram, Condense setup guide and demo script go in `docs/`.

## Run everything locally (one process, no Kafka)

```bash
pip install kafka-python aiohttp      # aiohttp is only needed by the bridge
python -m scripts.dev_all             # then open http://localhost:8080
```

`scripts/dev_all.py` starts gen, fleetstate, dispatcher, slaguard and alertrouter,
each in its own thread, plus the bridge and dashboard. They all share one in-memory
bus. Defaults are `SIM_SPEED=4 SEED=42 SCENARIO=demo BRIDGE_PORT=8080`; override
any of them with environment variables. The server binds 127.0.0.1 unless you set
`DEV_ALL_HOST=0.0.0.0`. Every 10 s it prints a one-line status: events per second,
open orders, on-time for Dabba and the naive arm, breaches avoided, moves, alerts
and p50 latency.

Demo timeline in sim minutes (with SIM_SPEED=4, 1 sim minute is 15 wall seconds):

| T+ | Event |
|---|---|
| 0 | Warm fleet: 8 vans, 12 open orders |
| 3 | Tight express order to Koramangala 5th Block |
| 4.5 | Two express orders behind Silk Board (BTM Layout 1st Stage, Madiwala) |
| 6 | Silk Board jam ×0.3 for 15 min. slaguard flags the threatened orders, then Dabba moves them to vans that can go around the junction (critical alert, then move, then breach_avoided) |
| 12 | VAN-04 breaks down for 10 min; its stops are spread over the rest of the fleet |
| 18 | City-wide rain ×0.7 for 12 min |

The dashboard can also inject a jam, rain or a breakdown (`POST /api/inject`,
20 s cooldown per kind; set `INJECT_TOKEN` to require the `X-Inject-Token` header).

## Run on Condense

One image (`Dockerfile`) serves every role; pick one with `ROLE=gen|fleetstate|dispatcher|slaguard|alertrouter|bridge`
and `BUS=kafka`. Environment variables, topics and message schemas are listed in
[CONTRACT.md](CONTRACT.md). Kafka credentials are entered in the Condense UI only
and are never logged.

## Tests

```bash
python -m pytest tests -q
```

## License

MIT (see LICENSE).
