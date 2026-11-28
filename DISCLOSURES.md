# Disclosures

Configure 2026 asks every team to say which tools they used, what those tools produced and how the team checked the output. This page answers those three questions for Dabba, built by team Vidhi (Vidhi Sonkar, solo).

## AI tools

**Claude Code (Anthropic)**, an AI coding assistant, was used throughout the build. It produced:

- **Platform research.** It summarised the Condense documentation and Condense's public sample repositories: custom applications, connectors, the Split utility, Kafka access and limits. The deployment guide in `docs/condense-setup.md` is based on that research. Items not confirmed in the live UI are marked as such in the guide.
- **Architecture planning and design review.** It drafted the topic layout, message schemas, role split and algorithms in `CONTRACT.md`, and reviewed the design for gaps.
- **Most of the code.** This covers the pipeline apps (`apps/`), the shared library (`lib/`), the bridge (`bridge/`), the dashboard (`dashboard/`) and the local runner (`scripts/dev_all.py`).
- **Tests** (`tests/`) and **documentation**: this file, `README.md`, the `docs/` folder and the architecture diagram.
- **The demo video script** (`docs/demo-script.md`).

## What the team member did

Vidhi Sonkar:

- directed the product and made the decisions: the problem, the target user, scope, trade-offs and what to cut
- set up the Condense workspace, the Kafka topics and access, and the GitHub repository
- reviewed the code and documents
- deployed and verified the pipeline on Condense
- recorded and narrated the demo video

## How the output was checked

- **Automated tests.** 56+ pytest tests cover the travel model, ETA and risk maths, insertion, local search (including randomised fleets, where it must never return a worse plan), every pipeline role, malformed input, and the naive baseline's scoring. They are run with `python -m pytest tests -q`.
- **End-to-end runs.** The full pipeline (`python -m scripts.dev_all`) was run end to end repeatedly. Each run was checked against measured KPIs: events per second, on-time % for both arms, breaches avoided, moves, alerts and pipeline latency. The scripted scenario was also checked to behave as described: jam, then alert, then move, then `breach_avoided`; and breakdown, then relocation.
- **Manual review** of the dashboard in a browser: map, decisions and alerts feeds, KPI chart, inject buttons and pipeline waterfall.
- **Verification on Condense.** The topics, deployed blocks, logs and the pipeline canvas were checked against the shared kafka-sandbox cluster.

## Data, credentials and privacy

- **All data is synthetic.** Vans, GPS, orders, traffic events and weather come from the seeded generator in `apps/gen.py`. Neighbourhood and junction coordinates are approximate positions hand-placed from public maps. No real customer, driver or company data is used.
- **No credentials given to AI tools.** No event credentials (Kafka usernames or passwords, Condense logins) were given to AI tools. Credentials are entered by the team member in the Condense and hosting UIs only, are never committed, and are never logged by the code.
- **No other teams' work.** No other team's code or private material was given to AI tools or reused.
- **No personal data.** No personal data was given to AI tools.

## Third-party libraries and assets

| Component | Use | License |
|---|---|---|
| kafka-python | Kafka client | Apache-2.0 |
| aiohttp | Bridge HTTP/WebSocket server | Apache-2.0 |
| pytest | Tests | MIT |
| MapLibre GL JS 4.7.1 (CDN) | Dashboard map | BSD-3-Clause |
| CARTO Dark Matter basemap, OpenStreetMap data | Map tiles | CARTO terms; © OpenStreetMap contributors (ODbL), attributed on the map |
| Google Fonts: Inter, JetBrains Mono | Typography | SIL Open Font License 1.1 |

No code was copied from other projects. Condense's public sample repositories were read for conventions (environment variable names, Dockerfile shape) but not copied.

## Build window

Dabba was built entirely during the hackathon build window, starting Saturday 28 November 2026 (IST). No part of it existed before.
