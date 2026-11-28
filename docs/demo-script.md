# Demo video plan (under 5 minutes)

These are talking points, not a teleprompter script. Each beat lists what to show and what to get across. Say it in your own words. Slight pauses and restarts are fine; the demo should feel like you showing your own tool to a colleague.

**Rule to respect:** say clearly, early, that the vans, orders and traffic are simulated. The suggested line is in beat 2.

## Before you record

- **Warm up the board 10 minutes early.** Start `python -m scripts.dev_all` (or open the Condense-fed dashboard) about 10 minutes before recording, so the KPI chart has history and a few deliveries are scored.
  - If you want the scripted jam on camera rather than the button, restart gen (or `dev_all`) about 1 minute before the live-demo beat. The scripted jam fires at T+6 sim-min, which is **1:30 wall** after start at `SIM_SPEED=4`. With the same seed, the same orders arrive at the same sim times on every run, so a rehearsal tells you what the take will look like. Each loop opens at peak demand, so the board is busy from the start.
  - The scripted VAN-04 breakdown fires at T+12 (3:00 wall) and lasts 20 sim-min.
  - The buttons work any time. Each kind has a 20 s cooldown, shown as a ring on the button.
- **Screen:** 1440x900 if you can (Settings → Display), browser zoom 100%, a single clean browser window, bookmarks bar hidden.
- **Quiet:** Windows notifications off (Focus assist / Do not disturb), Discord, WhatsApp and mail closed, no Kafka credentials or `.env` visible anywhere. Close the Condense ENV panels before you share the screen.
- **Recorder:**
  - **Win+Alt+R** starts and stops Xbox Game Bar recording of the active window. Check that the microphone is on in the Game Bar capture settings.
  - Or **OBS** with a 1440x900 canvas, 30 fps, display capture plus mic. Do a 10-second test and listen back.
- **Tabs ready, in order:**
  1. dashboard
  2. Condense pipeline canvas
  3. one Condense block's logs
  4. the GitHub repo (README)
  5. one slide for "how it thinks" (the formulas below, or `docs/architecture.svg`)
- Record in 2–3 takes by section if that is easier, and trim them together. Aim for 4:30 so there is margin.

## Shot list

| Time | Beat | On screen |
|---|---|---|
| 0:00–0:25 | 1. Cold open: the payoff | Dashboard, mid-jam |
| 0:25–0:55 | 2. Problem and user | Dashboard map, HSR Layout and Silk Board |
| 0:55–1:45 | 3. It really runs on Condense | Condense canvas → block logs → dashboard pipeline waterfall |
| 1:45–3:15 | 4. Live demo with the inject buttons | Dashboard |
| 3:15–3:50 | 5. How it thinks | One slide |
| 3:50–4:20 | 6. Completeness | GitHub README, tests, docs |
| 4:20–4:50 | 7. Impact and next steps | Dashboard KPI tiles |

### 1. Cold open: the payoff (0:00–0:25)

Show: press **Silk Board jam**. The junction goes red. A critical alert appears, then a "Moved ORD-… VAN-a→VAN-b" decision, then a green `breach_avoided`. Zoom the browser or point the cursor at the decision text.

Say, roughly:

- "Silk Board just jammed. Two express orders were about to be late."
- "Dabba moved them to a van that goes around the junction. Here's the reason in plain words, and here's the alert saying the breach was avoided."
- "That took a couple of seconds, end to end, through Condense."

### 2. Problem and user (0:25–0:55)

Show: the map around the HSR Layout hub with the vans moving; click a van to open its card.

- "I'm Vidhi. This is Dabba: a dispatch copilot for a quick-commerce dark store in HSR Layout, Bengaluru."
- "One dispatcher, eight vans, 20 to 30 minute promises, and Silk Board junction between the store and half the customers."
- "When traffic turns, the plan from ten minutes ago is wrong, and today they find out when a customer calls."
- **Simulation disclosure:** "Everything you'll see is simulated: the vans, GPS, orders and traffic come from a seeded generator I built. The pipeline, the decisions and the numbers are real computations on that data."

### 3. It really runs on Condense (0:55–1:45)

Show, in order:

1. The **Condense pipeline canvas**. Trace the path with the cursor: dabbagen (Custom Input Connector) → fleetstate → dispatcher → slaguard → alertrouter. Point at the topic names on the lines.
2. Click **dispatcher**: show it is Running, with live CPU and memory, and scroll its **logs** to a `replan (...)` line.
3. Back on the dashboard, the **Pipeline** waterfall: the hop timings of the latest decision.

Say:

- "Each block is its own container on Condense, talking only through Kafka topics with my team prefix."
- "There are two Condense apps built from one repo: the generator as an input connector, and one transform image deployed four times. An environment variable picks the role."
- "The last transform, alertrouter, splits alerts into critical and info topics."
- "It's a closed loop: the generator's vans follow the dispatcher's plan, so every decision changes the next GPS ping."
- "This waterfall is the actual latency of the last decision through the pipeline."

### 4. Live demo with the inject buttons (1:45–3:15)

Show: let one cycle play out per button. Point at the alerts and decisions feeds, the van timeline at the bottom and the dashed grey "naive" route for a selected van.

- **Silk Board jam.** "Watch the order of events: first every route gets fresh ETAs, so the threat shows up as alerts; a moment later it re-plans." Read one decision out loud; its "arrives N min sooner" is the change in that order's arrival time. (If Silk Board is already jammed, the next free junction is jammed instead and a toast says so.)
- **Van breakdown.** "VAN-04 is stuck for twenty minutes. The stops that can't wait move to other vans, each with its own reason; the ones that can wait stay." (If VAN-04 has no open stops or is already broken down, the busiest running van breaks down instead and a toast says so.)
- **Rain.** "City-wide slowdown. ETAs stretch everywhere, and it only re-plans where that actually helps." (If it is already raining, the button makes it a heavier ×0.55 downpour.)
- Click a van and show the dashed route. "This is what a naive dispatcher would be doing with the same van: nearest van, first come first served, never re-plans."

### 5. How it thinks (3:15–3:50, one slide)

Slide content, one line each:

- The travel model is shared by the simulator, Dabba and the naive baseline.
- Breach risk = Φ((ETA − promise) / σ). σ grows with driving time and stops ahead, and widens near a disruption.
- Insertion cost = extra minutes + 3 × lateness + 4 × risk (express counts double) + a load-balance term.
- Local search: relocate risky orders, then 2-opt. It accepts a change only if it saves ≥ 1.5 min, and each order can move at most once per 5 sim-min, so the plan doesn't thrash.

Say: "It's deliberately explainable. Every change has a cost and a reason a dispatcher can check."

### 6. Completeness (3:50–4:20)

Show: the GitHub README (scroll the "Judge in 60 seconds" section and the architecture diagram), then run `python -m pytest tests -q` in a terminal: every test passes in a few seconds (63 at the time of writing). Mention `docs/condense-setup.md`.

- "Everything is in the repo: one-command local replay, the Condense setup steps, the message schemas and formulas, and over 60 automated tests."
- "The README also lists the limitations honestly. Straight-line movement, compressed sim time, one hub."

### 7. Impact and next steps (4:20–4:50)

Show: the KPI tiles and the Dabba vs naive chart.

- "Same orders, same traffic, same travel model: this is how many late deliveries Dabba prevented compared with a naive dispatcher." Point at the "late + at risk" line for both arms. Read the breaches-avoided and on-time numbers as they are on screen; don't promise a fixed figure.
- "Next: real telematics through Condense's device connectors, a road-network travel model, learning the uncertainty from delivery history, and multiple hubs."
- "Thanks for watching."

## What is simulated (say it, and don't imply otherwise)

| Simulated | Real |
|---|---|
| Vans, GPS pings, orders, traffic jams, rain, breakdowns | The Condense pipeline, Kafka topics and deployed blocks |
| Sim time runs 4x faster than wall time | The dispatch decisions, risk predictions and alerts computed on that data |
| Neighbourhood and junction coordinates (approximate) | The measured pipeline latency and event rate |
| The naive dispatcher is a simulated baseline | The on-time comparison, computed the same way for both arms |

## If something goes wrong while recording

| Problem | What to do |
|---|---|
| Health pill in the header shows a problem | Check the bridge is running and that it is the only bridge connected to the cluster. `/healthz` and `/api/state` on the bridge show whether messages are arriving |
| Button says it's cooling down | Wait for the ring to finish (20 s) |
| No decision after a jam | Not every jam threatens an order. Wait for the next scripted jam, or restart gen and wait 1:30 |
| Numbers look flat | The board needs about 10 minutes of history; keep it running before you record |
