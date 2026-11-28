# Deploying Dabba on Condense

This guide takes Dabba from this repository to a running pipeline on the Condense-managed Kafka cluster (kafka-sandbox), with the dashboard fed live from it. It describes how the pipeline is actually deployed. Allow about an hour the first time.

UI labels can differ between Condense workspaces. Anything marked **[verify in UI]** is a menu path or field name taken from the Condense documentation that was not checked against the live console. Check it there and correct this file if it differs.

> **Credentials.** Kafka usernames and passwords are typed into the Condense ENV fields (use the Password type for `KAFKA_PASSWORD`) or your hosting provider's secret settings, and nowhere else. Never put them in this repo, in `.env.example`, in screenshots or in the demo video.

## 0. What you will end up with

| Block | Condense type | Application | ROLE |
|---|---|---|---|
| dabbagen | Custom Input Connector | `dabbagen` | `gen` |
| fleetstate | Custom Transform | `dabbacore` | `fleetstate` |
| dispatcher | Custom Transform | `dabbacore` | `dispatcher` |
| slaguard | Custom Transform | `dabbacore` | `slaguard` |
| alertrouter | Custom Transform | `dabbacore` | `alertrouter` |

That is 5 deployed blocks: two custom applications, with `dabbacore` deployed four times. The hackathon limit is 10 connectors and 10 topics. The bridge and dashboard are a sixth block: `dabbacore` v1.0.2 deployed with `ROLE=bridge` and "Expose HTTPs Server" on (step 7).

Both applications build from the same `Dockerfile` at the repo root:

- base image `python:3.11-slim`
- `COPY . .` and nothing else: there is **no pip step**
- `PYTHONPATH=/app/vendor`, where `vendor/` holds an unmodified copy of `kafka-python` 3.0.13 (Apache-2.0), the pipeline's only dependency
- entrypoint `python -m apps.main`

`kafka-python` is vendored because the Condense builder could not reliably reach PyPI. The `ROLE` ENV decides which app runs.

## 1. Prerequisites

- A Condense workspace role of **Admin or Maintainer**. Developers can build but cannot publish or deploy.
- The kafka-sandbox connection details from the hackathon portal:
  - bootstrap server(s) `host:port`
  - security protocol (`SASL_SSL`)
  - SASL mechanism (`SCRAM-SHA-512`)
  - your team username and password
  - the ACL prefix, which is `vidhi`
- The GitHub repository with this code, pushed to the branch you will build from (for example `main`).

## 2. Create the topics

In **Kafka Management → Kafka Topics** **[verify in UI]**, create these nine topics with the exact names below. Topic names must match exactly between blocks, otherwise the canvas will not draw the lines.

| # | Topic | Partitions | Cleanup policy | Retention |
|---|---|---|---|---|
| 1 | `vidhi.gps.raw` | 1 | delete | 1 day |
| 2 | `vidhi.orders.raw` | 1 | delete | 1 day |
| 3 | `vidhi.traffic.raw` | 1 | delete | 1 day |
| 4 | `vidhi.fleet.state` | 1 | delete | 1 day |
| 5 | `vidhi.dispatch.plan` | 1 | delete | 1 day |
| 6 | `vidhi.alerts.raw` | 1 | delete | 1 day |
| 7 | `vidhi.kpi.compare` | 1 | delete | 1 day |
| 8 | `vidhi.alerts.critical` | 1 | delete | 1 day |
| 9 | `vidhi.alerts.info` | 1 | delete | 1 day |

A retention of 1 day is enough. If you turn on the dispatcher's optional restart resync (`RESYNC_ON_START=true`), keep at least a few hours, because it reads `orders.raw` and `dispatch.plan` back from the start. Partition counts cannot be reduced later, so use 1.

If the portal uses a different prefix, set `TOPIC_PREFIX` to match on every block and on the bridge.

## 3. Link GitHub and create the two applications

**Applications → Create Application**, twice:

| Field | dabbagen | dabbacore |
|---|---|---|
| Git provider / repository / branch | GitHub, this repo, `main` | same |
| Application Name | `dabbagen` | `dabbacore` |
| Publish as a custom | **Input Connector** | **Transform** |
| About | Simulated dark store: vans, GPS, orders, traffic | Dabba fleetstate / dispatcher / slaguard / alertrouter (ROLE env) |

- Use lowercase letters only in application names.
- The branch cannot be changed after the first build.
- The "publish as" type must be right at creation time, or the app will not appear in the correct catalogue when you deploy.
- **Draft expiry.** Drafts inactive for about 3 hours are deleted by the hackathon rules. The code is safe in GitHub, but publish soon after building so the deployable version is not lost.

Select **Develop Application**. The browser IDE opens on the repo, and the `Dockerfile` at the root is what Condense builds.

## 4. Build and publish

1. In the IDE, select **Build Application**. Accept the suggested image name, and use a lowercase tag such as `v1.0.0`.
2. Watch the build logs. There is no `pip install`, so the build does not touch PyPI and finishes quickly. It only copies the repo, including `vendor/`.
3. Select **Publish Application**, confirm the type and version, and add a note.

Published versions cannot be changed. To change code: push to GitHub, build, publish a new version, then switch the deployed blocks to it. `dabbacore` is currently at **v1.0.1**.

Do this for both `dabbagen` and `dabbacore`.

## 5. Optional smoke test (ROLE=echo)

To prove that a container can authenticate and move one message before deploying the real roles:

1. Deploy `dabbacore` as a custom transform with the [block ENVs](#block-envs) and `ROLE=echo`, `IN_TOPICS=gps.raw`, `OUT_TOPICS=fleet.state`.
2. Open the block's logs. Expect:
   - `KafkaBus brokers=1 protocol=SASL_SSL auth=SCRAM-SHA-512 user=set ...`
   - `kafka consumer group=vidhi.echo topics=['vidhi.gps.raw']`

   Credentials are never printed. You only see `user=set` or `user=MISSING`.
3. Publish `{"vanId":"VAN-01","lat":12.91,"lon":77.64}` to `vidhi.gps.raw` (for example from the IDE's test panel **[verify in UI]**) and check that it comes back on `vidhi.fleet.state` with `"echo": true` and a trace hop.
4. **Delete the echo block** once it works. It frees a connector slot, and it must not keep writing into `vidhi.fleet.state`.

## 6. Deploy the pipeline

### Block ENVs

Every block gets the same seven variables. Only `ROLE` changes.

| ENV | Value |
|---|---|
| `ROLE` | `gen`, `fleetstate`, `dispatcher`, `slaguard` or `alertrouter` |
| `TOPIC_PREFIX` | `vidhi` (the default, set explicitly) |
| `KAFKA_BROKERS` | kafka-sandbox bootstrap `host:port` from the portal (comma-separate several) |
| `KAFKA_SECURITY_PROTOCOL` | `SASL_SSL` |
| `KAFKA_SASL_MECHANISM` | `SCRAM-SHA-512` |
| `KAFKA_USERNAME` | team username (enter in Condense, never commit) |
| `KAFKA_PASSWORD` | team password, as a **Password**-type ENV (never commit) |

Everything else uses the code defaults: `BUS=kafka`, `SIM_SPEED=4`, `SEED=42`, `VAN_COUNT=8`, `SCENARIO=demo`, `SCENARIO_LOOP_MIN=12`, `ORDER_RATE_PER_MIN=1.5`, `LOG_LEVEL=INFO`. If you change `SIM_SPEED`, change it on every block and on the bridge.

### Blocks

Each role has its input and output topics built in, so `IN_TOPICS` / `OUT_TOPICS` are not needed. The table shows what each block reads and writes. Fill the deploy form's own input and output topic fields with these full names, because the canvas draws its lines from them **[verify in UI]**.

Deploy the consumers first, then the generator. New consumer groups start at the latest offset, so this way nothing gen publishes at start-up is missed.

| Order | Block | Deploy as | `ROLE` | Reads | Writes |
|---|---|---|---|---|---|
| 1 | alertrouter | Transform → Custom → dabbacore | `alertrouter` | `vidhi.alerts.raw` | `vidhi.alerts.critical`, `vidhi.alerts.info` |
| 2 | slaguard | Transform → Custom → dabbacore | `slaguard` | `vidhi.fleet.state`, `vidhi.dispatch.plan`, `vidhi.traffic.raw`, `vidhi.orders.raw` | `vidhi.alerts.raw` |
| 3 | dispatcher | Transform → Custom → dabbacore | `dispatcher` | `vidhi.orders.raw`, `vidhi.traffic.raw`, `vidhi.fleet.state` | `vidhi.dispatch.plan`, `vidhi.kpi.compare` |
| 4 | fleetstate | Transform → Custom → dabbacore | `fleetstate` | `vidhi.gps.raw`, `vidhi.traffic.raw` | `vidhi.fleet.state` |
| 5 | dabbagen | Input Connector → Custom → dabbagen | `gen` | `vidhi.traffic.raw`, `vidhi.dispatch.plan` | `vidhi.gps.raw`, `vidhi.orders.raw`, `vidhi.traffic.raw` |

Notes:

- alertrouter sends `severity == "critical"` to `alerts.critical` and `warning` / `info` to `alerts.info`, unchanged. Condense's no-code Split utility can do the same job with one rule (`severity` Equals `critical` → `vidhi.alerts.critical`, everything else → `vidhi.alerts.info`); deploy one or the other, not both.
- Consumer groups are `vidhi.<role>` automatically, so they satisfy the prefix ACL.
- Optional: `RESYNC_ON_START=true` on the dispatcher rebuilds its open orders from `orders.raw` and `dispatch.plan` after a restart (best effort).

When all five are running, expect these log lines:

| Block | Log line |
|---|---|
| gen | `gen started: 8 vans, scenario=demo ...`, then `scenario: tight express order ...` about 45 s later |
| dispatcher | `replan (traffic_search): N move(s), cost A -> B in X ms` after the jam |
| slaguard | alert lines |
| fleetstate | nothing special; it heartbeats each van every 2 s |

## 7. Run the bridge and dashboard against kafka-sandbox

The bridge is a small aiohttp server and runs outside Condense. It consumes `fleet.state`, `dispatch.plan`, `kpi.compare`, `traffic.raw` and the three alert topics, serves the dashboard, and publishes dashboard injects to `vidhi.traffic.raw`. It needs `kafka-python` and `aiohttp`; both are vendored in the image, so it runs on Condense like the other blocks.

### On Condense (what the submission uses)

1. In the `dabbacore` app, turn on **Expose HTTPs Server** (this adds a `portNumber` variable) and publish a new version (v1.0.2).
2. Deploy it with `ROLE=bridge`, `portNumber=8080`, and the same Kafka variables as the other blocks.
3. Open the HTTPS URL Condense shows for the deployment. That is the dashboard.

### Locally (Windows PowerShell)

```powershell
pip install -r requirements-bridge.txt
$env:ROLE = "bridge"; $env:BUS = "kafka"; $env:TOPIC_PREFIX = "vidhi"
$env:KAFKA_BROKERS = "<bootstrap host:port from the portal>"
$env:KAFKA_SECURITY_PROTOCOL = "SASL_SSL"; $env:KAFKA_SASL_MECHANISM = "SCRAM-SHA-512"
$env:KAFKA_USERNAME = Read-Host "Kafka username"
$env:KAFKA_PASSWORD = Read-Host "Kafka password"
python -m bridge.server        # open http://localhost:8080
```

The variables live only in that PowerShell session. Do not write them to a file in the repo.

### Hosted (public dashboard URL)

Any Python host that runs a long-lived web process and supports WebSockets will work.

| Setting | Value |
|---|---|
| Build command | `pip install -r requirements.txt aiohttp` |
| Start command | `python -m bridge.server` |
| Environment | the block ENVs above with `ROLE=bridge`, credentials set as secrets in the host's dashboard |
| Port | the host's `PORT` variable is picked up automatically |

`render.yaml` in the repo root is a ready blueprint for Render. Its secret values are marked `sync: false`, so Render asks for them and they never live in git.

Optional: set `INJECT_TOKEN` to stop strangers pressing the inject buttons. Injects without a matching `X-Inject-Token` header then get 401, and the dashboard prompts for the token once per browser session. If you set it, put the token in the submission notes for judges. Independently of the token, each inject kind has a 20-second cooldown (HTTP 429 with `Retry-After`).

> **Run only one bridge at a time.** Every bridge joins the same consumer group, `vidhi.bridge`. With 1-partition topics, a second bridge (for example your laptop while the hosted one runs) takes the partitions away from the first, and one of the dashboards goes quiet. Stop the local bridge before judging.

Check it works:

- `GET /healthz` returns `{"ok": true, "lastMsgAgeMs": ...}` with a small age.
- `GET /api/state` returns the full live snapshot (fleet, plans, alerts, KPIs, traffic, decisions) as JSON.
- The dashboard header shows events per second and p50 latency instead of "bridge offline" or "waiting for events".

## 8. Give judges access

- **Dashboard.** Put the hosted URL in the README (`<DASHBOARD_URL>`) and the submission form.
- **Condense pipeline.** Invite the judges' emails to the workspace with a read-only role, or share the pipeline canvas link if the workspace allows link sharing **[verify in UI]**. Put the details in the README (`<CONDENSE_PIPELINE_URL>`, `<CONDENSE_ACCESS_NOTE>`).
- **Repo.** Make it public, or add the organisers as collaborators, before the deadline.
- Leave all blocks running through judging. Check the canvas the morning of judging: every block should be running and the dashboard's KPI chart should be moving.

## 9. Troubleshooting

| Symptom (block logs) | Likely cause | Fix |
|---|---|---|
| `kafka consumer connect failed (NoBrokersAvailable ...)` repeating | Wrong `KAFKA_BROKERS`, or TLS/plaintext mismatch | Copy the bootstrap address exactly. Try `SASL_PLAINTEXT` if the port is non-TLS, or `SASL_SSL` if it is TLS. The app retries with backoff and recovers once the settings are right |
| Authentication failed / `SaslAuthenticationFailed` | Wrong SASL mechanism or credentials | Match `KAFKA_SASL_MECHANISM` to the portal (`SCRAM-SHA-512` here; some clusters use `SCRAM-SHA-256` or `PLAIN`). Re-enter the password in the ENV field |
| `SASL enabled but KAFKA_USERNAME/KAFKA_PASSWORD not set` | ENV missing on this block | Every block needs the block ENVs, including the bridge |
| SSL certificate or hostname errors | Private CA or name mismatch | Set `KAFKA_SSL_CAFILE` (path in the image) or, as a last resort, `KAFKA_SSL_CHECK_HOSTNAME=false` |
| `TopicAuthorizationFailed` | Topic outside the `vidhi.` ACL, or topic not created | Check `TOPIC_PREFIX=vidhi` and that all 9 topics exist with exact names |
| `GroupAuthorizationFailed` | Consumer group outside the ACL | Leave `KAFKA_GROUP_ID` unset (it defaults to `vidhi.<role>`); any custom value is forced to start with the prefix |
| `ModuleNotFoundError: No module named 'kafka'` | Image built without `vendor/`, or `PYTHONPATH` overridden | Make sure `vendor/` is committed and that no ENV overrides `PYTHONPATH` (the Dockerfile sets it to `/app/vendor`) |
| Build stalls or fails at a pip step | An old Dockerfile that still runs `pip install` | Build from a commit with the vendored Dockerfile; it has no network step |
| Canvas shows blocks but no lines | Topic fields in the deploy form differ from the topic names | Make the form's input and output topics exactly `vidhi.…` as in step 6 |
| Dashboard map moves but no plans or KPIs | dispatcher not running, or restarted and lost its open orders | Check the dispatcher logs. `RESYNC_ON_START=true` rebuilds open orders after a restart |
| Dashboard quiet although the pipeline runs | Two bridges in group `vidhi.bridge` | Stop the extra bridge (see step 7) |
| Draft app vanished | 3-hour inactivity deletion of drafts | Code is in GitHub. Re-create the app from the repo, build and publish. Published versions are not drafts |
| Cannot deploy another block | 10-connector limit | Remove the echo smoke-test block. Use alertrouter or the Split utility, not both |
| Generator restarted, vans jump | gen holds the physical state in memory | Expected. Vans restart at their seeded start positions with a fresh warm start, and the dispatcher re-plans from the next pings |

## Checklist

- [ ] 9 topics created, exact names
- [ ] `dabbagen` (Input Connector) and `dabbacore` (Transform, v1.0.1) built and published
- [ ] (optional) echo smoke test passed, echo block deleted
- [ ] alertrouter, slaguard, dispatcher, fleetstate and dabbagen deployed with the block ENVs, all running
- [ ] Bridge hosted, `/healthz` ok, dashboard live at `<DASHBOARD_URL>`
- [ ] Judges given access; README placeholders filled
