# RouteGuard — 5-minute demo video script

**Format:** screen recording of the live dashboard + terminal, voiceover
(or captions) following the beats below. Record at 1080p. Start the demo
fresh (`python3 run_demo.py`) so the scripted events land on cue.
Timings are elapsed time since the demo starts.

---

**0:00–0:35 — The problem (title slide / talking head / captions)**
"Every day, delivery fleets around Jakarta and Tangerang lose money
and risk lives in the hours between something going wrong on the road
and anyone finding out about it. Route deviations, fuel theft,
dangerous driving, engines overheating — all discovered in
end-of-day reports. RouteGuard turns the telemetry trucks already
produce into alerts in under a second, streamed through Condense."

**0:35–1:05 — Architecture in one breath (show README diagram)**
"GPS and CAN-like telemetry lands on `vehicles.telemetry.raw`.
On Condense, five stages run as a streaming pipeline: validate —
bad events go to a dead-letter topic, never silently dropped;
enrich with the assigned route and geofence; detect; score; and
route alerts with severity and anti-spam cooldowns. The dashboard
just subscribes to `fleet.state` and `fleet.alerts`."

**1:05–1:40 — The live fleet (dashboard, map view)**
Show the map: geofence outline, four routes, six trucks moving.
"Six trucks out of our Pasar Kemis warehouse, Tangerang. Green is
healthy. Watch the fleet table: every driver carries a live safety
score over a rolling 60-second window."
→ TRK-06's LOW FUEL alert lands (~0:05). Point it out briefly.

**1:40–2:30 — The aggressive driver (follow TRK-04)**
"TRK-04's driver is in a hurry." OVERSPEED alert fires; a harsh
braking alert follows; the safety score visibly falls into the 50s.
"This is the coaching conversation, with evidence: sustained
speeding over 80, harsh braking events, all timestamped. No alert
spam — the router cools each alert type down for 30 seconds."

**2:30–3:20 — The overheating engine (follow TRK-05)**
HEALTH_WARNING lands (~1:25), then HEALTH_CRITICAL (~1:45).
"TRK-05's coolant crossed 105 degrees — that's a warning. At 112
it escalates to critical. This truck gets pulled in for inspection
today, instead of breaking down on the toll road next week.
Predictive maintenance starts with thresholds you trust."

**3:20–4:30 — The headline act: deviation → geofence exit (TRK-03)**
ROUTE_DEVIATION alert (~0:50, point it out in the feed), then the
truck crosses the dashed geofence line and turns red (~1:30).
"TRK-03 left Route R-C. First the deviation alert — 150 metres off
route, sustained. Then it crossed the operating geofence, and the
alert is high severity. This is the moment a fleet manager calls
the driver — while the truck is still moving, not tomorrow."

**4:30–5:00 — Close (dashboard wide + README Condense section)**
"RouteGuard: one pipeline on Condense — validate, enrich, detect,
score, route — turning raw telemetry into decisions in under a
second. It runs locally with one command, and the same topics and
transforms deploy to a Condense workspace unchanged; the mapping
is documented in the repo. Built by Team Acokletik for Configure
2026. Thank you."

---

## Recording checklist
- [ ] Fresh `python3 run_demo.py` start; browser at 100% zoom, dark room lighting off notifications
- [ ] Confirm all four beats fired in rehearsal: LOW_FUEL, OVERSPEED + HARSH_BRAKING + score drop, HEALTH_WARNING → CRITICAL, ROUTE_DEVIATION → GEOFENCE_EXIT
- [ ] Keep total length ≤ 5:00; trim the architecture beat first if long
- [ ] End card: repo URL + team name (Acokletik · CFG-ZUX2)
