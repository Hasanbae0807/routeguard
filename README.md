# RouteGuard — Real-Time Geofence & Driver-Safety Alerts for Delivery Fleets

**Configure 2026 · Condense × Bosch MPS · Team Acokletik (CFG-ZUX2)**

RouteGuard watches a last-mile delivery fleet the way a fleet manager
wishes their spreadsheet could: **live**. The second a truck leaves its
operating geofence, drifts off its assigned route, speeds, brakes
harshly, or its engine starts to overheat, an alert lands on the
operations dashboard — in under a second, while something can still be
done about it, not in tomorrow morning's report.

## The problem

A fleet operator running 10–50 delivery vehicles around Jabodetabek
(Tangerang–Jakarta) typically learns about route deviations, fuel and
cargo theft, and dangerous driving from end-of-day manual recaps. By
then the goods are gone and the risky driver has already had his
accident. The data to prevent this — GPS and vehicle telemetry —
already streams off every truck; what's missing is a real-time
pipeline that turns it into decisions.

## What RouteGuard does

- **Geofence alerting** — edge-triggered alert the moment a vehicle
  exits the operating geofence polygon.
- **Route deviation** — sustained (>5 s) distance >150 m from the
  assigned route polyline raises an alert; it clears when the vehicle
  returns.
- **Driver safety scoring** — overspeed (sustained 3 s), harsh braking
  and harsh acceleration feed a rolling 60-second safety score per
  driver, so coaching is based on evidence, not anecdotes.
- **Vehicle health early warning** — coolant-temperature thresholds
  warn at 105 °C and escalate at 112 °C, before the roadside breakdown;
  low-fuel alerting included.
- **Alert routing without the spam** — severity levels plus a
  per-(vehicle, alert type) cooldown, so an operator sees signal,
  not a flood.
- **Data quality built in** — malformed events are dead-lettered to a
  DLQ topic with the rejection reason, never silently dropped.

The demo fleet is synthetic (sandbox data, per the rules): six trucks
with drivers, routes and scripted behaviours around Tangerang–Jakarta —
including one truck that leaves its route and exits the geofence, one
aggressive driver, and one engine slowly overheating.

## Architecture

Ingestion, processing, transformation and routing run as a streaming
pipeline on **Condense** (managed Kafka). The dashboard and the
telemetry simulator use the same topic contract and can run anywhere.

```mermaid
flowchart LR
    SIM["Telemetry simulator<br/>(synthetic GPS + CAN-like)"] -->|vehicles.telemetry.raw| VAL
    subgraph CONDENSE["Condense streaming pipeline"]
        VAL["1 · Validate<br/>schema + ranges"] -->|vehicles.telemetry.clean| ENR["2 · Enrich<br/>route + geofence + driver"]
        VAL -->|vehicles.telemetry.dlq| DLQ["Dead letters"]
        ENR --> DET["3 · Detect<br/>geofence · deviation · overspeed<br/>harsh driving · health"]
        DET --> SCO["4 · Score<br/>60 s rolling safety score"]
        SCO --> RTR["5 · Alert router<br/>severity + cooldown"]
    end
    RTR -->|fleet.alerts| DASH["Dashboard<br/>live map + alert feed (SSE)"]
    SCO -->|fleet.state| DASH
```

Stage-by-stage mapping to a Condense workspace (topics, transforms,
connection settings) lives in [`CONDENSE.md`](CONDENSE.md).

## Run the demo

Requirements: Python 3.10+. The local demo uses **only the standard
library** — no installs, no cluster.

```bash
python3 run_demo.py            # then open http://127.0.0.1:8765
```

You will see six trucks leave the Pasar Kemis warehouse area. Watch
for, in order: TRK-06's low-fuel alert, TRK-04's overspeed and harsh
braking (its safety score falls), TRK-05's coolant warning escalating
to critical, and TRK-03 drifting off Route R-C, raising a route
deviation alert, then exiting the operating geofence (red, ~t+90 s).

To run the identical pipeline against a Condense workspace's managed
Kafka instead of the in-process bus, fill in `.env` from
`.env.example` (bootstrap servers + SASL) and run the same command —
`bus.py` selects the Kafka transport automatically.

## Tests

```bash
python3 -m pytest test_geo.py test_pipeline.py   # or any assert-based runner
```

9 tests: geodesy (haversine, point-in-polygon, polyline distance),
validation → DLQ, geofence edge trigger, sustained-overspeed timing,
harsh-braking score penalty, health escalation, and a full
simulator→pipeline smoke test.

## Layout

```
bus.py          topic transport: LocalBus (demo) / KafkaBus (Condense)
geo.py          haversine, point-in-polygon, polyline distance
simulator.py    synthetic fleet: routes, drivers, scripted behaviours
pipeline.py     validate → enrich → detect → score → route
server.py       stdlib HTTP + SSE dashboard server
index.html      single-page live map dashboard (no external assets)
test_geo.py     geodesy unit tests
test_pipeline.py  pipeline unit + smoke tests
run_demo.py     one-command demo
CONDENSE.md     how the pipeline maps onto a Condense workspace
DEMO-SCRIPT.md  the 5-minute demo video script
```

## Rules compliance & disclosure

- Synthetic sandbox data only; no real vehicles, no live
  infrastructure.
- Backend and pipeline built from scratch during the 48-hour build
  window (28–29 Nov 2026).
- **AI disclosure:** this project was built with the help of an AI
  coding assistant, as permitted by the Configure 2026 rules.
