"""Dashboard server (stdlib only).

Serves a single-page live dashboard and streams pipeline output:
  GET /            dashboard (index.html)
  GET /api/state   latest fleet.state snapshot as JSON
  GET /api/stream  Server-Sent Events: {"kind":"state",...} and
                   {"kind":"alert",...} messages as they happen

The server subscribes to the same bus topics a production deployment
would expose from Condense, so it works unchanged on LocalBus or
KafkaBus.
"""
import json
import os
import queue
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from pipeline import ALERTS, STATE

_HERE = os.path.dirname(os.path.abspath(__file__))


class Dashboard:
    def __init__(self, bus):
        self.latest_state = {"vehicles": {}}
        self.alerts = []            # newest first, capped
        self._clients = []
        self._lock = threading.Lock()
        bus.subscribe(STATE, self._on_state)
        bus.subscribe(ALERTS, self._on_alert)

    def _on_state(self, msg):
        self.latest_state = msg
        self._broadcast({"kind": "state", "data": msg})

    def _on_alert(self, msg):
        with self._lock:
            self.alerts.insert(0, msg)
            del self.alerts[100:]
        self._broadcast({"kind": "alert", "data": msg})

    def _broadcast(self, msg):
        with self._lock:
            clients = list(self._clients)
        for q in clients:
            try:
                q.put_nowait(msg)
            except queue.Full:
                pass

    def subscribe_client(self):
        q = queue.Queue(maxsize=200)
        with self._lock:
            self._clients.append(q)
        return q

    def unsubscribe_client(self, q):
        with self._lock:
            if q in self._clients:
                self._clients.remove(q)


def make_handler(dash):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_GET(self):
            if self.path == "/":
                path = os.path.join(_HERE, "index.html")
                with open(path, "rb") as f:
                    body = f.read()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/api/state":
                payload = dict(dash.latest_state)
                payload["recent_alerts"] = dash.alerts[:20]
                body = json.dumps(payload).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/api/stream":
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.end_headers()
                q = dash.subscribe_client()
                try:
                    self.wfile.write(b"data: " + json.dumps(
                        {"kind": "state", "data": dash.latest_state}).encode() + b"\n\n")
                    self.wfile.flush()
                    while True:
                        msg = q.get(timeout=15)
                        self.wfile.write(b"data: " + json.dumps(msg).encode() + b"\n\n")
                        self.wfile.flush()
                except Exception:
                    pass
                finally:
                    dash.unsubscribe_client(q)
            else:
                self.send_response(404)
                self.end_headers()

    return Handler


def serve(bus, host="127.0.0.1", port=8765):
    dash = Dashboard(bus)
    httpd = ThreadingHTTPServer((host, port), make_handler(dash))
    print(f"RouteGuard dashboard: http://{host}:{port}")
    httpd.serve_forever()
