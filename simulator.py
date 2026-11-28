"""Synthetic vehicle telemetry generator (sandbox data only).

Simulates a small last-mile delivery fleet around Tangerang–Jakarta
(Jabodetabek, Indonesia). Each vehicle follows an assigned route
polyline and emits one telemetry event per second: GPS + speed +
CAN-like fields (rpm, coolant temperature, fuel).

Four scripted behaviours make the demo deterministic:
  TRK-03  deviates from its route and leaves the operating geofence
  TRK-04  aggressive driver: overspeed bursts + harsh braking
  TRK-05  coolant temperature climbs -> early overheat warning
  TRK-06  starts with low fuel
TRK-01 / TRK-02 are well-behaved controls.
"""
import math
import random
import threading
import time

from geo import haversine_m, bearing_deg, interpolate

# ---------------------------------------------------------------- geography
WAREHOUSE = (-6.1704, 106.5570)  # Pasar Kemis, Tangerang

# Operating geofence: Tangerang city -> West Jakarta corridor.
# The northern edge dips close above Route R-C (margin ~0.5-1 km) so
# TRK-03's scripted detour crosses it at ~t=90 s, inside the demo.
OPERATING_AREA = [
    (-6.285, 106.470),
    (-6.285, 106.760),
    (-6.235, 106.800),
    (-6.140, 106.790),
    (-6.148, 106.700),
    (-6.160, 106.600),
    (-6.145, 106.520),
    (-6.130, 106.465),
]

ROUTES = {
    "R-A": [WAREHOUSE, (-6.178, 106.600), (-6.190, 106.640),
            (-6.200, 106.690), (-6.208, 106.725)],
    "R-B": [WAREHOUSE, (-6.200, 106.580), (-6.240, 106.600),
            (-6.262, 106.645)],
    "R-C": [WAREHOUSE, (-6.165, 106.610), (-6.155, 106.660),
            (-6.150, 106.710)],
    "R-D": [WAREHOUSE, (-6.185, 106.590), (-6.205, 106.615),
            (-6.190, 106.650), (-6.168, 106.620)],
}

DRIVERS = {
    "TRK-01": ("Budi S.", "R-A"),
    "TRK-02": ("Sari W.", "R-B"),
    "TRK-03": ("Joko P.", "R-C"),
    "TRK-04": ("Rian D.", "R-D"),
    "TRK-05": ("Agus T.", "R-B"),
    "TRK-06": ("Dewi L.", "R-A"),
}


class Vehicle:
    def __init__(self, vid, route_id, rng):
        self.vid = vid
        self.route_id = route_id
        self.path = ROUTES[route_id]
        self.pos = self.path[0]
        self.wp_idx = 1
        self.direction = 1
        self.speed = 0.0
        self.target_speed = 42.0
        self.coolant = 88.0
        self.fuel = 78.0
        self.odometer = rng.uniform(40_000, 120_000)
        self.rng = rng
        self.detour_target = None
        self.detour_phase = 0  # TRK-03 scripting

    # ------------------------------------------------------------ movement
    def _step_toward(self, target, dt):
        dist = haversine_m(self.pos, target)
        step = self.speed / 3.6 * dt
        if dist <= max(step, 1.0):
            self.pos = target
            return True
        self.pos = interpolate(self.pos, target, step / dist)
        return False

    def tick(self, t, dt, now=None):
        self._behave(t, dt)
        # accelerate / decelerate toward target speed (max 2.2 m/s^2)
        dv = self.target_speed - self.speed
        max_dv = 2.2 * 3.6 * dt
        self.speed += max(-max_dv, min(max_dv, dv))

        if self.detour_target is not None:
            if self._step_toward(self.detour_target, dt):
                self.detour_target = None
        else:
            target = self.path[self.wp_idx]
            if self._step_toward(target, dt):
                nxt = self.wp_idx + self.direction
                if nxt < 0 or nxt >= len(self.path):
                    self.direction *= -1
                    nxt = self.wp_idx + self.direction
                self.wp_idx = nxt

        # CAN-like fields
        rpm = 850 + self.speed * 24 + self.rng.uniform(-40, 40)
        if self.vid == "TRK-05" and t > 30:
            self.coolant = min(118.0, self.coolant + 0.32 * dt)
        else:
            self.coolant += self.rng.uniform(-0.15, 0.15)
            self.coolant = max(84.0, min(93.0, self.coolant))
        self.fuel = max(0.0, self.fuel - self.speed * dt * 0.00035)
        self.odometer += self.speed / 3.6 * dt / 1000.0

        nxt = self.detour_target or self.path[self.wp_idx]
        return {
            "vehicle_id": self.vid,
            "driver": DRIVERS[self.vid][0],
            "route_id": self.route_id,
            "ts": now if now is not None else time.time(),
            "lat": round(self.pos[0] + self.rng.uniform(-0.00004, 0.00004), 6),
            "lon": round(self.pos[1] + self.rng.uniform(-0.00004, 0.00004), 6),
            "speed_kmh": round(max(0.0, self.speed), 1),
            "heading_deg": round(bearing_deg(self.pos, nxt), 0),
            "rpm": int(rpm),
            "coolant_c": round(self.coolant, 1),
            "fuel_pct": round(self.fuel, 1),
            "odometer_km": round(self.odometer, 2),
            "ignition": True,
        }

    # ------------------------------------------------------- scripted behaviour
    def _behave(self, t, dt):
        if self.vid == "TRK-03":
            # t=35s: leave the route heading north, fast, out of the
            # geofence (crosses the dipped northern edge at ~t=90s).
            # t=175s: come back and rejoin the route.
            if 35 <= t < 175 and self.detour_phase == 0:
                self.detour_target = (-6.148, 106.575)  # outside OPERATING_AREA
                self.detour_phase = 1
                self.target_speed = 72.0
            elif t >= 175 and self.detour_phase == 1:
                self.detour_target = self.path[1]
                self.detour_phase = 2
                self.target_speed = 42.0
            elif self.detour_phase == 2 and self.detour_target is None:
                self.detour_phase = 3
        elif self.vid == "TRK-04":
            # Aggressive: 12 s fast bursts (95 km/h) then a harsh brake.
            cycle = t % 24
            if cycle < 11:
                self.target_speed = 95.0
            elif cycle < 12:
                self.speed = 24.0  # harsh brake: instant drop this tick
                self.target_speed = 30.0
            else:
                self.target_speed = 45.0
        elif self.vid == "TRK-06":
            self.fuel = min(self.fuel, 11.5)


def run_simulator(bus, topic="vehicles.telemetry.raw", tick_s=1.0,
                  interval_s=None, stop_event=None):
    """tick_s = simulated seconds per tick; interval_s = real sleep
    between ticks (defaults to tick_s, i.e. real time). Tests pass a
    tiny interval_s to fast-forward simulated time."""
    rng = random.Random(42)
    vehicles = [Vehicle(vid, DRIVERS[vid][1], rng) for vid in DRIVERS]
    t = 0.0
    base = time.time()
    sleep_s = tick_s if interval_s is None else interval_s
    while stop_event is None or not stop_event.is_set():
        for v in vehicles:
            # event time = base + simulated elapsed, so detectors that
            # reason about durations behave identically in real time
            # and in fast-forward test runs.
            bus.publish(topic, v.tick(t, tick_s, now=base + t))
        t += tick_s
        time.sleep(sleep_s)


def start_simulator(bus, **kw):
    stop = threading.Event()
    th = threading.Thread(target=run_simulator, args=(bus,),
                          kwargs={**kw, "stop_event": stop}, daemon=True)
    th.start()
    return stop
