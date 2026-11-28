# Running RouteGuard on Condense

RouteGuard's pipeline is built stage-for-stage the way a Condense
pipeline runs: producers publish to topics, transforms consume and
republish, and a router fans alerts out. The code in `routeguard/`
talks to topics only through `routeguard/bus.py`, so moving from the
local demo to a Condense workspace is configuration, not a rewrite.

## 1. Topics to create in the team workspace

| Topic | Producer | Consumer | Content |
|---|---|---|---|
| `vehicles.telemetry.raw` | telemetry generator (or the starter-kit GPS/CAN generators) | validation transform | raw GPS + CAN-like events, JSON |
| `vehicles.telemetry.clean` | validation transform | enrichment + detectors | schema-valid events only |
| `vehicles.telemetry.dlq` | validation transform | ops dashboard | rejected events + rejection reason |
| `fleet.alerts` | alert router | dashboard, notification sinks | routed alerts with severity |
| `fleet.state` | scoring transform | dashboard | per-vehicle snapshot, 1 s cadence |

## 2. Pipeline stages (Condense transform = code reference)

| # | Stage | Condense role | Code |
|---|---|---|---|
| 1 | Validate & dead-letter | transform on `raw` → `clean` / `dlq` | `pipeline.validate()` |
| 2 | Enrich | join event with route polylines + geofence definition | `pipeline._process()` + `simulator.ROUTES / OPERATING_AREA` |
| 3 | Detect | parallel keyed state per `vehicle_id`: geofence (point-in-polygon), route deviation (distance to polyline, 5 s sustained), overspeed (3 s sustained), harsh braking/acceleration (per-second Δv), coolant thresholds | `pipeline._process()` |
| 4 | Score | 60 s rolling window aggregation → driver safety score | `VehicleState.penalties` |
| 5 | Route alerts | severity mapping + per-(vehicle, type) 30 s cooldown, edge-triggered for state changes | end of `pipeline._process()` |

All detector state is keyed by `vehicle_id` and all duration logic
uses the event timestamp (event time), matching how a Condense/Kafka
Streams transform behaves under replay or fast-forward.

## 3. Point the code at the workspace

Condense provides a managed Kafka cluster per workspace. Export the
connection details from the workspace and run:

```bash
cp .env.example .env   # fill in the workspace values
set -a; source .env; set +a
python3 run_demo.py
```

`bus.make_bus()` selects `KafkaBus` automatically when
`CONDENSE_BOOTSTRAP_SERVERS` is set; otherwise it uses the in-process
`LocalBus` (same topics, same message shapes) for the offline demo.

## 4. What runs where

- **On Condense:** ingestion, validation, transformation, detection,
  scoring, alert routing (stages 1–5 above) — the streaming backbone.
- **Anywhere (our choice):** the telemetry simulator (sandbox data
  source) and the dashboard (`routeguard/server.py`, stdlib HTTP + SSE)
  which subscribes to `fleet.state` / `fleet.alerts`.
