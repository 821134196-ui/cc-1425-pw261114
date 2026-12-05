#!/usr/bin/env python3
"""Tiny dependency-aware HTTP service used as the real local drill target.

Endpoints:
  GET  /health            -> 200 {service, deps_ok, delay_ms}
  GET  /work?depth=n      -> calls deps recursively; fails closed if a dep fails
  POST /admin/delay       {"ms": 120}  artificial per-request latency
  POST /admin/reset       delay -> 0
  GET  /admin/state       current injected state

The injected delay lives *inside the process*: SIGKILL/SIGTERM of the
controller cannot undo it — it persists until reset or the service itself
restarts. That is what makes "executor dies, action still effective" real.

Config via env:
  SERVICE_NAME, SERVICE_PORT, SERVICE_DEPS  ("host:port,host:port"),
  SERVICE_PIDFILE
"""

from __future__ import annotations

import json
import os
import signal
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NAME = os.environ.get("SERVICE_NAME", "svc")
PORT = int(os.environ.get("SERVICE_PORT", "8080"))
DEPS = [
    tuple(x.rsplit(":", 1))
    for x in os.environ.get("SERVICE_DEPS", "").split(",")
    if x.strip()
]
PIDFILE = os.environ.get("SERVICE_PIDFILE", "")

_state_lock = threading.Lock()
_delay_ms: float = 0.0
_started = time.time()


class Handler(BaseHTTPRequestHandler):
    server_version = f"drillsvc/{NAME}"

    def log_message(self, *args):  # quiet
        pass

    # ------------------------------------------------------------- helpers
    def _send(self, code: int, payload: dict) -> None:
        body = json.dumps(payload).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _sleep_injected(self) -> None:
        with _state_lock:
            d = _delay_ms
        if d:
            time.sleep(d / 1000.0)

    # ---------------------------------------------------------- dependency
    @staticmethod
    def _call_dep(host: str, port: str, depth: int) -> tuple[bool, str]:
        url = f"http://{host}:{port}/work?depth={depth}"
        try:
            with urllib.request.urlopen(url, timeout=2.0) as r:
                return r.status == 200, f"{host}:{port}"
        except (urllib.error.URLError, OSError, TimeoutError):
            return False, f"{host}:{port}"

    # --------------------------------------------------------------- GET
    def do_GET(self) -> None:
        self._sleep_injected()
        path = self.path.split("?", 1)[0]
        if path == "/health":
            deps_ok = True
            for host, port in DEPS:
                # depth=1 so the dependency executes its own dependency checks
                # (depth=0 would short-circuit and make health checks blind).
                ok, _ = self._call_dep(host, port, 1)
                if not ok:
                    deps_ok = False
            with _state_lock:
                d = _delay_ms
            self._send(200 if deps_ok else 503, {
                "service": NAME,
                "deps_ok": deps_ok,
                "delay_ms": d,
                "uptime_s": round(time.time() - _started, 3),
            })
            return
        if path == "/work":
            depth = 0
            if "?" in self.path:
                for kv in self.path.split("?", 1)[1].split("&"):
                    if kv.startswith("depth="):
                        depth = int(kv.split("=", 1)[1] or 0)
            failed = []
            if depth > 0:
                for host, port in DEPS:
                    ok, who = self._call_dep(host, port, depth - 1)
                    if not ok:
                        failed.append(who)
            self._send(200 if not failed else 503, {
                "service": NAME,
                "depth": depth,
                "failed_deps": failed,
            })
            return
        if path == "/admin/state":
            with _state_lock:
                d = _delay_ms
            self._send(200, {"service": NAME, "delay_ms": d, "pid": os.getpid()})
            return
        self._send(404, {"error": "not found"})

    # -------------------------------------------------------------- POST
    def do_POST(self) -> None:
        path = self.path.split("?", 1)[0]
        if path not in ("/admin/delay", "/admin/reset"):
            self._send(404, {"error": "not found"})
            return
        length = int(self.headers.get("Content-Length", 0) or 0)
        try:
            data = json.loads(self.rfile.read(length) or b"{}")
        except json.JSONDecodeError:
            self._send(400, {"error": "bad json"})
            return
        global _delay_ms
        with _state_lock:
            if path == "/admin/delay":
                _delay_ms = float(max(0, int(data.get("ms", 0))))
            else:
                _delay_ms = 0.0
            current = _delay_ms
        self._send(200, {"service": NAME, "delay_ms": current})


def main() -> None:
    if PIDFILE:
        with open(PIDFILE, "w", encoding="utf-8") as f:
            f.write(str(os.getpid()))
    server = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    server.daemon_threads = True

    def _shutdown(signum, frame):
        # shutdown() must run off the serve_forever() thread, or it deadlocks.
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)
    try:
        server.serve_forever()
    finally:
        if PIDFILE:
            try:
                os.unlink(PIDFILE)
            except OSError:
                pass
        server.server_close()


if __name__ == "__main__":
    main()
