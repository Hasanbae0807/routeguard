#!/usr/bin/env python3
"""Run the full RouteGuard demo locally:

  simulator -> pipeline (validate/enrich/detect/score/route) -> dashboard

    python3 run_demo.py [--port 8765]

With CONDENSE_BOOTSTRAP_SERVERS set (see .env.example) the same
pipeline runs against a Condense workspace's managed Kafka instead of
the in-process bus.
"""
import argparse

from bus import make_bus
from pipeline import Pipeline
from server import serve
from simulator import start_simulator


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8765)
    ap.add_argument("--host", default="127.0.0.1")
    args = ap.parse_args()

    bus = make_bus()
    pipeline = Pipeline(bus)
    pipeline.attach()
    pipeline.start_state_publisher()
    start_simulator(bus)
    serve(bus, host=args.host, port=args.port)


if __name__ == "__main__":
    main()
