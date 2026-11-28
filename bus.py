"""Transport abstraction.

The pipeline only ever talks to topics through this interface:

    bus.publish(topic, message_dict)
    bus.subscribe(topic, handler)

Two implementations with the SAME topic contract:

- LocalBus  — in-process pub/sub. Zero dependencies; used for the local
  demo and for tests.
- KafkaBus  — Apache Kafka client (kafka-python). Point it at a
  Condense workspace (managed Kafka) via environment variables and the
  identical pipeline runs on Condense with no code changes:

      CONDENSE_BOOTSTRAP_SERVERS=...   (comma separated)
      CONDENSE_SECURITY_PROTOCOL=SASL_SSL
      CONDENSE_SASL_MECHANISM=PLAIN
      CONDENSE_SASL_USERNAME=...
      CONDENSE_SASL_PASSWORD=...

Topics used by RouteGuard:
    vehicles.telemetry.raw    simulator  -> validation
    vehicles.telemetry.clean  validation -> enrichment + detectors
    vehicles.telemetry.dlq    validation -> (dead letters, bad events)
    fleet.alerts              detectors  -> alert router -> dashboard
    fleet.state               scoring    -> dashboard (live snapshot)
"""
import json
import os
import threading


class LocalBus:
    def __init__(self):
        self._subs = {}
        self._lock = threading.Lock()
        self.log = []  # (topic, message) — handy for tests/debugging

    def subscribe(self, topic, handler):
        with self._lock:
            self._subs.setdefault(topic, []).append(handler)

    def publish(self, topic, message):
        with self._lock:
            handlers = list(self._subs.get(topic, []))
            self.log.append((topic, message))
        for h in handlers:
            h(message)


class KafkaBus:
    """Kafka-backed bus for running the same pipeline on Condense."""

    def __init__(self, group_id="routeguard"):
        from kafka import KafkaProducer, KafkaConsumer  # lazy import

        bootstrap = os.environ["CONDENSE_BOOTSTRAP_SERVERS"]
        common = {}
        protocol = os.environ.get("CONDENSE_SECURITY_PROTOCOL")
        if protocol:
            common["security_protocol"] = protocol
            common["sasl_mechanism"] = os.environ.get("CONDENSE_SASL_MECHANISM", "PLAIN")
            common["sasl_plain_username"] = os.environ.get("CONDENSE_SASL_USERNAME", "")
            common["sasl_plain_password"] = os.environ.get("CONDENSE_SASL_PASSWORD", "")
        self._producer = KafkaProducer(
            bootstrap_servers=bootstrap.split(","),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            **common,
        )
        self._consumer_cls = KafkaConsumer
        self._common = common
        self._bootstrap = bootstrap.split(",")
        self._group_id = group_id
        self._threads = []

    def publish(self, topic, message):
        self._producer.send(topic, message)

    def subscribe(self, topic, handler):
        consumer = self._consumer_cls(
            topic,
            bootstrap_servers=self._bootstrap,
            group_id=self._group_id,
            value_deserializer=lambda b: json.loads(b.decode("utf-8")),
            auto_offset_reset="latest",
            **self._common,
        )

        def _run():
            for record in consumer:
                handler(record.value)

        t = threading.Thread(target=_run, daemon=True)
        t.start()
        self._threads.append(t)


def make_bus():
    if os.environ.get("CONDENSE_BOOTSTRAP_SERVERS"):
        return KafkaBus()
    return LocalBus()
