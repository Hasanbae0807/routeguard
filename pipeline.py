"""RouteGuard streaming pipeline.

Stage-for-stage this is the Condense pipeline (see condense/README.md):

  vehicles.telemetry.raw
    -> [1 validate]  bad events -> vehicles.telemetry.dlq
    -> [2 enrich]    attach route polyline + geofence + driver meta
    -> [3 detect]    geofence / route deviation / overspeed /
                     harsh driving / vehicle health   (parallel checks)
    -> [4 score]     rolling 60 s driver safety score + fleet state
    -> [5 route]     severity + per-(vehicle,type) cooldown -> fleet.alerts
  fleet.state is republished every second for the dashboard.

Everything is keyed by vehicle_id and processed in event time using the
event timestamp, exactly as a Kafka Streams / Condense transform would.
"""
import threading
import time
from collections import deque

from geo import point_in_polygon, point_to_polyline_m
from simulator import OPERATING_AREA, ROUTES

RAW = "vehicles.telemetry.raw"
CLEAN = "vehicles.telemetry.clean"
DLQ = "vehicles.telemetry.dlq"
ALERTS = "fleet.alerts"
STATE = "fleet.state"

SPEED_LIMIT_KMH = 80.0
DEVIATION_LIMIT_M = 150.0
DEVIATION_CLEAR_M = 100.0
HARSH_BRAKE_KMH_PER_S = 16.0
HARSH_ACCEL_KMH_PER_S = 12.0
COOLANT_WARN_C = 105.0
COOLANT_CRIT_C = 112.0
LOW_FUEL_PCT = 15.0
WINDOW_S = 60.0

PENALTIES = {  # safety-score points lost per event inside the window
    "HARSH_BRAKING": 8,
    "HARSH_ACCEL": 5,
    "OVERSPEED": 6,
    "ROUTE_DEVIATION": 10,
    "GEOFENCE_EXIT": 15,
}

SEVERITY = {
    "GEOFENCE_EXIT": "high",
    "ROUTE_DEVIATION": "medium",
    "OVERSPEED": "medium",
    "HARSH_BRAKING": "low",
    "HARSH_ACCEL": "low",
    "HEALTH_WARNING": "medium",
    "HEALTH_CRITICAL": "high",
    "LOW_FUEL": "low",
}

REQUIRED = ("vehicle_id", "ts", "lat", "lon", "speed_kmh")


def validate(event):
    """Return an error string, or None when the event is clean."""
    if not isinstance(event, dict):
        return "not an object"
    for f in REQUIRED:
        if f not in event:
            return f"missing field {f}"
    if not (-90 <= event["lat"] <= 90 and -180 <= event["lon"] <= 180):
        return "lat/lon out of range"
    if not (0 <= event["speed_kmh"] <= 220):
        return "speed out of range"
    return None


class VehicleState:
    def __init__(self, vid):
        self.vid = vid
        self.last = None            # last clean event
        self.prev_speed = None
        self.inside = True
        self.deviating = False
        self.deviation_since = None
        self.overspeed_since = None
        self.overspeed_active = False  # penalty charged once per episode
        self.health_level = 0       # 0 ok, 1 warning, 2 critical
        self.low_fuel_sent = False
        self.penalties = deque()    # (ts, points)
        self.score = 100.0
        self.alerts_total = 0


class Pipeline:
    def __init__(self, bus, cooldown_s=30.0):
        self.bus = bus
        self.states = {}
        self.cooldown_s = cooldown_s
        self._last_alert = {}       # (vehicle, type) -> ts
        self.stats = {"raw": 0, "clean": 0, "dlq": 0, "alerts": 0}
        self._lock = threading.Lock()

    # ------------------------------------------------------------------ API
    def attach(self):
        self.bus.subscribe(RAW, self._on_raw)

    def start_state_publisher(self, interval_s=1.0):
        def _run():
            while True:
                self.bus.publish(STATE, self.snapshot())
                time.sleep(interval_s)
        threading.Thread(target=_run, daemon=True).start()

    # -------------------------------------------------------------- stage 1+2
    def _on_raw(self, event):
        with self._lock:
            self.stats["raw"] += 1
            err = validate(event)
            if err:
                self.stats["dlq"] += 1
                self.bus.publish(DLQ, {"error": err, "event": event})
                return
            self.stats["clean"] += 1
            self.bus.publish(CLEAN, event)
            self._process(event)

    # -------------------------------------------------------------- stage 3-5
    def _process(self, ev):
        vid = ev["vehicle_id"]
        st = self.states.get(vid)
        if st is None:
            st = self.states[vid] = VehicleState(vid)
        ts = ev["ts"]
        pos = (ev["lat"], ev["lon"])
        alerts = []

        # --- geofence (edge-triggered)
        inside = point_in_polygon(pos, OPERATING_AREA)
        if st.inside and not inside:
            alerts.append(("GEOFENCE_EXIT",
                           f"{vid} left the operating geofence"))
        st.inside = inside

        # --- route deviation (sustained > limit for 5 s)
        route = ROUTES.get(ev.get("route_id", ""), [])
        if route:
            dev = point_to_polyline_m(pos, route)
            if dev > DEVIATION_LIMIT_M:
                if st.deviation_since is None:
                    st.deviation_since = ts
                elif ts - st.deviation_since >= 5 and not st.deviating:
                    st.deviating = True
                    alerts.append(("ROUTE_DEVIATION",
                                   f"{vid} is {dev:.0f} m off its route"))
            elif dev < DEVIATION_CLEAR_M:
                st.deviation_since = None
                st.deviating = False

        # --- overspeed (sustained 3 s)
        overspeed_first = False
        if ev["speed_kmh"] > SPEED_LIMIT_KMH:
            if st.overspeed_since is None:
                st.overspeed_since = ts
            elif ts - st.overspeed_since >= 3:
                alerts.append(("OVERSPEED",
                               f"{vid} at {ev['speed_kmh']:.0f} km/h "
                               f"(limit {SPEED_LIMIT_KMH:.0f})"))
                st.overspeed_since = ts  # re-arm for continued speeding
                # score penalty only once per continuous speeding episode
                overspeed_first = not st.overspeed_active
                st.overspeed_active = True
        else:
            st.overspeed_since = None
            st.overspeed_active = False

        # --- harsh driving (per-second speed delta)
        if st.prev_speed is not None:
            dv = ev["speed_kmh"] - st.prev_speed
            if dv <= -HARSH_BRAKE_KMH_PER_S:
                alerts.append(("HARSH_BRAKING",
                               f"{vid} harsh braking ({dv:.0f} km/h in 1 s)"))
            elif dv >= HARSH_ACCEL_KMH_PER_S:
                alerts.append(("HARSH_ACCEL",
                               f"{vid} harsh acceleration (+{dv:.0f} km/h in 1 s)"))
        st.prev_speed = ev["speed_kmh"]

        # --- vehicle health
        coolant = ev.get("coolant_c")
        if coolant is not None:
            level = 2 if coolant > COOLANT_CRIT_C else 1 if coolant > COOLANT_WARN_C else 0
            if level > st.health_level:
                kind = "HEALTH_CRITICAL" if level == 2 else "HEALTH_WARNING"
                alerts.append((kind,
                               f"{vid} coolant at {coolant:.0f} °C — "
                               f"overheat risk, schedule inspection"))
            st.health_level = level
        fuel = ev.get("fuel_pct")
        if fuel is not None and fuel < LOW_FUEL_PCT and not st.low_fuel_sent:
            st.low_fuel_sent = True
            alerts.append(("LOW_FUEL", f"{vid} fuel at {fuel:.0f}%"))

        # --- stage 4: safety score over rolling window
        for kind, _msg in alerts:
            if kind == "OVERSPEED" and not overspeed_first:
                continue  # same episode already charged
            if kind in PENALTIES:
                st.penalties.append((ts, PENALTIES[kind]))
        while st.penalties and ts - st.penalties[0][0] > WINDOW_S:
            st.penalties.popleft()
        st.score = max(0.0, 100.0 - sum(p for _t, p in st.penalties))
        st.last = ev

        # --- stage 5: alert routing with cooldown
        for kind, msg in alerts:
            key = (vid, kind)
            last = self._last_alert.get(key, -1e18)
            edge = kind in ("GEOFENCE_EXIT", "HEALTH_WARNING",
                            "HEALTH_CRITICAL", "LOW_FUEL")
            if not edge and ts - last < self.cooldown_s:
                continue
            self._last_alert[key] = ts
            st.alerts_total += 1
            self.stats["alerts"] += 1
            self.bus.publish(ALERTS, {
                "ts": ts, "vehicle_id": vid, "type": kind,
                "severity": SEVERITY[kind], "message": msg,
                "lat": ev["lat"], "lon": ev["lon"],
            })

    # ---------------------------------------------------------------- state
    def snapshot(self):
        with self._lock:
            vehicles = {}
            for vid, st in self.states.items():
                if st.last is None:
                    continue
                if st.health_level == 2 or not st.inside:
                    status = "critical"
                elif st.health_level == 1 or st.deviating or st.score < 70:
                    status = "warning"
                else:
                    status = "ok"
                vehicles[vid] = {
                    "vehicle_id": vid,
                    "driver": st.last.get("driver"),
                    "route_id": st.last.get("route_id"),
                    "lat": st.last["lat"], "lon": st.last["lon"],
                    "speed_kmh": st.last["speed_kmh"],
                    "coolant_c": st.last.get("coolant_c"),
                    "fuel_pct": st.last.get("fuel_pct"),
                    "safety_score": round(st.score, 1),
                    "inside_geofence": st.inside,
                    "alerts_total": st.alerts_total,
                    "status": status,
                }
            return {"ts": time.time(), "vehicles": vehicles,
                    "stats": dict(self.stats),
                    "geofence": OPERATING_AREA,
                    "routes": ROUTES}
