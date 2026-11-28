import os
import sys
import time

sys.path.insert(0, os.path.dirname(__file__))

from bus import LocalBus
from pipeline import (ALERTS, DLQ, Pipeline)
from simulator import run_simulator, WAREHOUSE


def ev(vid="TRK-01", lat=None, lon=None, speed=40.0, ts=None, **kw):
    base = {
        "vehicle_id": vid, "driver": "Test", "route_id": "R-A",
        "ts": ts if ts is not None else time.time(),
        "lat": WAREHOUSE[0] if lat is None else lat,
        "lon": WAREHOUSE[1] if lon is None else lon,
        "speed_kmh": speed, "coolant_c": 90.0, "fuel_pct": 60.0,
    }
    base.update(kw)
    return base


def collect(bus, topic):
    out = []
    bus.subscribe(topic, out.append)
    return out


def test_invalid_event_goes_to_dlq():
    bus = LocalBus()
    dlq = collect(bus, DLQ)
    p = Pipeline(bus)
    p.attach()
    bus.publish("vehicles.telemetry.raw", {"vehicle_id": "X"})  # missing fields
    bus.publish("vehicles.telemetry.raw", ev(lat=999.0))         # bad lat
    assert len(dlq) == 2
    assert p.stats["dlq"] == 2 and p.stats["clean"] == 0


def test_geofence_exit_alert():
    bus = LocalBus()
    alerts = collect(bus, ALERTS)
    p = Pipeline(bus)
    p.attach()
    bus.publish("vehicles.telemetry.raw", ev())                              # inside
    bus.publish("vehicles.telemetry.raw", ev(lat=-6.055, lon=106.660))       # outside
    kinds = [a["type"] for a in alerts]
    assert "GEOFENCE_EXIT" in kinds


def test_overspeed_needs_sustained_3s():
    bus = LocalBus()
    alerts = collect(bus, ALERTS)
    p = Pipeline(bus)
    p.attach()
    t0 = time.time()
    bus.publish("vehicles.telemetry.raw", ev(speed=95.0, ts=t0))
    bus.publish("vehicles.telemetry.raw", ev(speed=95.0, ts=t0 + 1))
    assert not [a for a in alerts if a["type"] == "OVERSPEED"]
    bus.publish("vehicles.telemetry.raw", ev(speed=95.0, ts=t0 + 4))
    assert [a for a in alerts if a["type"] == "OVERSPEED"]


def test_harsh_braking_and_score_drop():
    bus = LocalBus()
    p = Pipeline(bus)
    p.attach()
    t0 = time.time()
    bus.publish("vehicles.telemetry.raw", ev(speed=70.0, ts=t0))
    bus.publish("vehicles.telemetry.raw", ev(speed=40.0, ts=t0 + 1))  # -30 km/h in 1 s
    st = p.states["TRK-01"]
    assert st.score <= 92.0  # 100 - 8 penalty


def test_health_warning_then_critical():
    bus = LocalBus()
    alerts = collect(bus, ALERTS)
    p = Pipeline(bus)
    p.attach()
    bus.publish("vehicles.telemetry.raw", ev(coolant_c=107.0))
    bus.publish("vehicles.telemetry.raw", ev(coolant_c=114.0))
    kinds = [a["type"] for a in alerts]
    assert "HEALTH_WARNING" in kinds and "HEALTH_CRITICAL" in kinds


def test_simulator_smoke_25_seconds():
    """Full loop: 25 simulated seconds must produce the scripted alerts."""
    bus = LocalBus()
    alerts = collect(bus, ALERTS)
    p = Pipeline(bus)
    p.attach()
    import threading
    stop = threading.Event()
    th = threading.Thread(target=run_simulator, args=(bus,),
                          kwargs={"tick_s": 1.0, "interval_s": 0.02,
                                  "stop_event": stop},
                          daemon=True)
    # 1 simulated second per tick, 20 ms real sleep -> ~25 sim-seconds in 0.5 s
    th.start()
    time.sleep(0.6)
    stop.set()
    snap = p.snapshot()
    assert len(snap["vehicles"]) == 6
    kinds = {(a["vehicle_id"], a["type"]) for a in alerts}
    assert ("TRK-06", "LOW_FUEL") in kinds
    assert ("TRK-04", "HARSH_BRAKING") in kinds
