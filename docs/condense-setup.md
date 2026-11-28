# Deploying Dabba on Condense

This guide takes Dabba from this repository to a running pipeline on the Condense-managed Kafka cluster (kafka-sandbox), with the dashboard fed live from it. Allow about an hour the first time.

It is based on the Condense documentation (v3.0.0, plus v2.6.0 pages where v3 has no equivalent) and Condense's public sample apps. UI labels can differ in the hackathon workspace. Anything marked **[verify in UI]** was not confirmed in the live console when this was written. Check it there and correct this file if it differs.

> **Credentials.** Kafka usernames and passwords are typed into the Condense ENV fields (masked) or your hosting provider's secret settings, and nowhere else. Never put them in this repo, in `.env.example`, in screenshots or in the demo video.

## 0. What you will end up with

| Block | Condense type | Application | ROLE |
|---|---|---|---|
| dabbagen | Custom Input Connector | `dabbagen` | `gen` |
| fleetstate | Custom Transform | `dabbacore` | `fleetstate` |
| dispatcher | Custom Transform | `dabbacore` | `dispatcher` |
| slaguard | Custom Transform | `dabbacore` | `slaguard` |
| alert split | Split utility | (no code) | (not applicable) |
| (only if Split is unavailable) | Custom Transform | `dabbacore` | `alertrouter` |

That is 5 deployed blocks, or 6 with the fallback. The hackathon limit is 10 connectors and 10 topics. The bridge and dashboard run outside Condense (step 8).

Both applications build from the same `Dockerfile` at the repo root:

- base image `python:3.11-slim`
- `pip install -r requirements.txt`, which installs only `kafka-python`
- entrypoint `python -m apps.main`

The `ROLE` ENV decides which app runs.

## 1. Prerequisites

- A Condense workspace role of **Admin or Maintainer**. Developers can build but cannot publish or deploy.
- The kafka-sandbox connection details from the hackathon portal:
  - bootstrap server(s) `host:port`
  - security protocol
  - SASL mechanism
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

A retention of 1 day is enough. Keep at least a few hours, because the dispatcher's restart resync reads `orders.raw` and `dispatch.plan` back from the start. Partition counts cannot be reduced later, so use 1.

If the portal created topics for you, or uses a different prefix, set `TOPIC_PREFIX` to match everywhere in steps 5–8.

## 3. Link GitHub and create the two applications

**Applications → Create Application**, twice:

| Field | dabbagen | dabbacore |
|---|---|---|
| Git provider / repository / branch | GitHub, this repo, `main` | same |
| Application Name | `dabbagen` | `dabbacore` |
| Publish as a custom | **Input Connector** | **Transform** |
| Version | `v1.0.0` | `v1.0.0` |
| About | Simulated dark store: vans, GPS, orders, traffic | Dabba fleetstate / dispatcher / slaguard (ROLE env) |

- Use lowercase letters only in application names. The docs disagree on whether digits and dashes are allowed.
- The branch cannot be changed after the first build.
- The "publish as" type must be right at creation time, or the app will not appear in the correct catalogue when you deploy.
- **Draft expiry.** Drafts inactive for about 3 hours are deleted by the hackathon rules (the "Expiry" field). The code is safe in GitHub, but publish soon after building so the deployable version is not lost.

Select **Develop Application**. The browser IDE opens on the repo, and the `Dockerfile` at the root is what Condense builds.

## 4. Build and publish

1. In the IDE, select **Build Application**.
   - **Docker Image Name**: accept the suggested name, or use something like `dabbagen` / `dabbacore`. A fully qualified name is needed only for an external registry. **[verify in UI: whether a registry is pre-filled]**
   - **Tag**: `v1.0.0`. Tags must be lowercase.
2. Watch the build logs. The only Python dependency is `kafka-python`, and the Dockerfile already uses `--default-timeout=120 --retries 10` for slow PyPI mirrors. A build takes a minute or two.
3. Select **Publish Application**, confirm the type and version, and add a note.

Published versions cannot be changed. To change code: push to GitHub, build, publish `v1.0.1`, then switch the deployed block to the new version in its configuration. No re-deploy is needed.

Do this for both `dabbagen` and `dabbacore`.

## 5. Smoke test first (ROLE=echo)

Before deploying the real roles, prove that a container can authenticate and move one message.

1. Deploy `dabbacore` as a custom transform (**Pipeline → + Add Transform → Custom → dabbacore → v1.0.0**). Set the input topic to `vidhi.gps.raw` and the output topic to `vidhi.fleet.state`. Give it the [shared Kafka ENVs](#shared-kafka-envs-every-block) plus:

   | ENV | Value |
   |---|---|
   | `ROLE` | `echo` |
   | `IN_TOPICS` | `gps.raw` |
   | `OUT_TOPICS` | `fleet.state` |

2. Open the block's logs. Expect:
   - `KafkaBus brokers=1 protocol=SASL_SSL auth=SCRAM-SHA-512 user=set ...`
   - `kafka consumer group=vidhi.echo topics=['vidhi.gps.raw']`

   Credentials are never printed. You only see `user=set` or `user=MISSING`.
3. In the IDE's **Test your application** panel:
   - **Publish** tab: publish `{"vanId":"VAN-01","lat":12.91,"lon":77.64}` to `vidhi.gps.raw`.
   - **Subscribe** tab: subscribe to `vidhi.fleet.state`.

   You should see the same message back with `"echo": true` and a trace hop. The IDE testers use a saved Broker Registry connection: **Settings → Manage → Broker Registry**, with the same bootstrap server, protocol, mechanism and credentials. **[verify in UI]**
4. **Delete the echo block** once it works. It frees a connector slot, and it must not keep writing into `vidhi.fleet.state`.

## 6. Deploy the pipeline

### Shared Kafka ENVs (every block)

| ENV | Value |
|---|---|
| `BUS` | `kafka` |
| `TOPIC_PREFIX` | `vidhi` |
| `KAFKA_BROKERS` | kafka-sandbox bootstrap `host:port` from the portal (comma-separate several) |
| `KAFKA_SECURITY_PROTOCOL` | `SASL_SSL` (use what the portal says; `SASL_PLAINTEXT` if the broker has no TLS) |
| `KAFKA_SASL_MECHANISM` | `SCRAM-SHA-512` (or `SCRAM-SHA-256` / `PLAIN`, per the portal) |
| `KAFKA_USERNAME` | (enter in Condense, never commit) |
| `KAFKA_PASSWORD` | (enter in Condense, never commit) |
| `LOG_LEVEL` | `INFO` |

### Per-block ENVs

Deploy in this order: the consumers first, then the generator. That way nothing gen publishes at start-up is missed, because new consumer groups start at the latest offset.

| Block | Deploy via | `ROLE` | `IN_TOPICS` | `OUT_TOPICS` | Other ENVs |
|---|---|---|---|---|---|
| slaguard | + Add Transform → Custom → dabbacore | `slaguard` | `fleet.state,dispatch.plan,traffic.raw,orders.raw` | `alerts.raw` | `SIM_SPEED=4` |
| dispatcher | + Add Transform → Custom → dabbacore | `dispatcher` | `orders.raw,traffic.raw,fleet.state` | `dispatch.plan,kpi.compare` | `SIM_SPEED=4`, `SEED=42`, `VAN_COUNT=8`, `RESYNC_ON_START=true` |
| fleetstate | + Add Transform → Custom → dabbacore | `fleetstate` | `gps.raw,traffic.raw` | `fleet.state` | `SIM_SPEED=4` |
| dabbagen | Connectors → Custom → dabbagen (Input) | `gen` | `traffic.raw,dispatch.plan` | `gps.raw,orders.raw,traffic.raw` | `SIM_SPEED=4`, `SEED=42`, `VAN_COUNT=8`, `SCENARIO=demo`, `SCENARIO_LOOP_MIN=12`, `ORDER_RATE_PER_MIN=1.5` |

Notes:

- `IN_TOPICS` / `OUT_TOPICS` take short names. Full names such as `vidhi.gps.raw` also work, because the prefix is never added twice. Each role has these defaults built in, so the ENVs are optional, but setting them explicitly documents the block.
- For **gen**, `OUT_TOPICS` is positional: gps, orders, traffic, in that order.
- Also fill the deploy form's own **input / output topic fields** with the full names (`vidhi.…`) from the table. The canvas draws its lines from those fields. **[verify in UI: field names, and whether the form passes them to the container as ENVs]**
- Use the same `SIM_SPEED` everywhere. Other roles follow gen's sim clock from `simTs`, but the bridge uses `SIM_SPEED` for display.
- Consumer groups are `vidhi.<role>` automatically, so they satisfy the prefix ACL.

When all four are running, expect these log lines:

| Block | Log line |
|---|---|
| gen | `gen started: 8 vans, scenario=demo ...`, then `scenario: tight express order ...` about 45 s later |
| dispatcher | `replan (traffic_search): N move(s), cost A -> B in X ms` after the jam |
| slaguard | alert lines |
| fleetstate | nothing special; it heartbeats each van every 2 s |

## 7. Alert routing: Split utility (or the fallback)

**Preferred: the no-code Split utility.** On the pipeline canvas, select **+ Add Transform → Utilities → Split** **[verify in UI: the utility is enabled in this workspace]**.

| Setting | Value |
|---|---|
| Input topic | `vidhi.alerts.raw` |
| Mode | First Match Only |
| Rule 1 | field `severity` **Equals** `critical` → output `vidhi.alerts.critical` |
| Rule 2 / default | everything else (`severity` NotEquals `critical`) → output `vidhi.alerts.info` |

Use the live preview to check a sample alert shaped like the ones slaguard emits:

```json
{"v":1,"alertId":"ALR-1a2b3c4d5e6f","severity":"critical","kind":"sla_risk","vanId":"VAN-03","orderId":"ORD-1019","riskPct":82,"predictedLateMin":9,"message":"..."}
```

**Fallback: if Split is not available,** deploy `dabbacore` once more:

| ENV | Value |
|---|---|
| `ROLE` | `alertrouter` |
| `IN_TOPICS` | `alerts.raw` |
| `OUT_TOPICS` | `alerts.critical,alerts.info` |

plus the shared Kafka ENVs. It routes `critical` to `alerts.critical` and `warning`/`info` to `alerts.info`, unchanged.

Either way, the bridge also reads `vidhi.alerts.raw` and de-duplicates by `alertId`, so the dashboard keeps working if this stage is down.

## 8. Run the bridge and dashboard against kafka-sandbox

The bridge is a small aiohttp server. It consumes `fleet.state`, `dispatch.plan`, `kpi.compare`, `traffic.raw` and the three alert topics, serves the dashboard, and publishes dashboard injects to `vidhi.traffic.raw`. It needs `kafka-python` and `aiohttp`.

### Locally (Windows PowerShell)

```powershell
pip install kafka-python aiohttp
$env:ROLE = "bridge"; $env:BUS = "kafka"; $env:TOPIC_PREFIX = "vidhi"
$env:KAFKA_BROKERS = "<bootstrap host:port from the portal>"
$env:KAFKA_SECURITY_PROTOCOL = "SASL_SSL"; $env:KAFKA_SASL_MECHANISM = "SCRAM-SHA-512"
$env:KAFKA_USERNAME = Read-Host "Kafka username"
$env:KAFKA_PASSWORD = Read-Host "Kafka password"
$env:SIM_SPEED = "4"
python -m bridge.server        # open http://localhost:8080
```

The variables live only in that PowerShell session. Do not write them to a file in the repo.

### Hosted (public dashboard URL)

Any Python host that runs a long-lived web process and supports WebSockets will work.

| Setting | Value |
|---|---|
| Build command | `pip install -r requirements.txt aiohttp` |
| Start command | `python -m bridge.server` |
| Environment | the shared Kafka ENVs above, set as secrets in the host's dashboard, plus `SIM_SPEED=4` |
| Port | the host's `PORT` variable is picked up automatically |

`render.yaml` in the repo root is a ready blueprint for Render. Its secret values are marked `sync: false`, so Render asks for them and they never live in git.

Optional: set `INJECT_TOKEN` to stop strangers pressing the inject buttons. The dashboard prompts for the token once per browser session. If you set it, put the token in the submission notes for judges.

> **Run only one bridge at a time.** Every bridge joins the same consumer group, `vidhi.bridge`. With 1-partition topics, a second bridge (for example your laptop while the hosted one runs) takes the partitions away from the first, and one of the dashboards goes quiet. Stop the local bridge before judging.

Check it works: `GET /healthz` returns `{"ok": true, "lastMsgAgeMs": ...}` with a small age, and the dashboard header shows events per second and p50 latency instead of "bridge offline" or "waiting for events".

## 9. Give judges access

- **Dashboard.** Put the hosted URL in the README (`<DASHBOARD_URL>`) and the submission form.
- **Condense pipeline.** Invite the judges' emails to the workspace with the **Viewer** role, which is read-only. Alternatively, share the pipeline canvas link if the workspace allows link sharing. **[verify in UI: Settings → members / roles]**
- **Repo.** Make it public, or add the organisers as collaborators, before the deadline.
- Leave all blocks running through judging. Check the canvas the morning of judging: every block should be green and the dashboard's KPI chart should be moving.

## 10. Troubleshooting

| Symptom (block logs) | Likely cause | Fix |
|---|---|---|
| `kafka consumer connect failed (NoBrokersAvailable ...)` repeating | Wrong `KAFKA_BROKERS`, or TLS/plaintext mismatch | Copy the bootstrap address exactly. Try `SASL_PLAINTEXT` if the port is non-TLS, or `SASL_SSL` if it is TLS. The app retries with backoff and recovers once the settings are right |
| Authentication failed / `SaslAuthenticationFailed` | Wrong SASL mechanism or credentials | Match `KAFKA_SASL_MECHANISM` to the portal: `SCRAM-SHA-512` is the Condense default, but some clusters use `SCRAM-SHA-256` or `PLAIN`. Re-enter the password in the ENV field |
| `SASL enabled but KAFKA_USERNAME/KAFKA_PASSWORD not set` | ENV missing on this block | Every block needs the shared Kafka ENVs, including the bridge |
| SSL certificate or hostname errors | Private CA or name mismatch | Set `KAFKA_SSL_CAFILE` (path in the image) or, as a last resort, `KAFKA_SSL_CHECK_HOSTNAME=false` |
| `TopicAuthorizationFailed` | Topic outside the `vidhi.` ACL, or topic not created | Check `TOPIC_PREFIX=vidhi` and that all 9 topics exist with exact names |
| `GroupAuthorizationFailed` | Consumer group outside the ACL | Leave `KAFKA_GROUP_ID` unset (it defaults to `vidhi.<role>`); any custom value is forced to start with the prefix |
| Canvas shows blocks but no lines | Topic fields in the deploy form differ from the topic names | Make the form's input and output topics exactly `vidhi.…` as in step 6 |
| Dashboard map moves but no plans or KPIs | dispatcher not running, or deployed before gen with old offsets | Check the dispatcher logs. `RESYNC_ON_START=true` rebuilds open orders after a restart |
| Dashboard quiet although the pipeline runs | Two bridges in group `vidhi.bridge` | Stop the extra bridge (see step 8) |
| Draft app vanished | 3-hour inactivity deletion of drafts | Code is in GitHub. Re-create the app from the repo, build and publish. Published versions are not drafts |
| Cannot deploy another block | 10-connector limit | Remove the echo smoke-test block. Use the Split utility or alertrouter, not both |
| Build fails at `pip install` with timeouts | Slow PyPI from the builder | Retry the build. The Dockerfile already sets a 120 s timeout and 10 retries, and `kafka-python` is pure Python with no compiled dependencies |
| Generator restarted, vans jump | gen holds the physical state in memory | Expected. Vans restart at the hub, and the dispatcher re-plans from the next pings |

## Checklist

- [ ] 9 topics created, exact names
- [ ] `dabbagen` (Input Connector) and `dabbacore` (Transform) built and published
- [ ] echo smoke test passed, echo block deleted
- [ ] slaguard, dispatcher, fleetstate, dabbagen deployed with the ENVs above, all green
- [ ] Split utility (or alertrouter) routing `vidhi.alerts.raw`
- [ ] Bridge hosted, `/healthz` ok, dashboard live at `<DASHBOARD_URL>`
- [ ] Judges invited as Viewers; README placeholders filled
