"""Local process supervision for the demo service group.

The supervisor only tracks pidfiles; processes are spawned in their own
session (start_new_session=True) so killing the controller never kills
the services. A disturbance therefore genuinely outlives the executor.
"""

from __future__ import annotations

import errno
import os
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

from .model import ServiceConfig

SERVICE_ENTRY = str(Path(__file__).resolve().parent.parent / "bin" / "demo_service.py")


class ServiceProcessError(RuntimeError):
    pass


class ServiceGroup:
    def __init__(self, services: list[ServiceConfig], run_dir: str | Path):
        self.services = {s.name: s for s in services}
        self.run_dir = Path(run_dir)
        self.pid_dir = self.run_dir / "pids"
        self.log_dir = self.run_dir / "service-logs"
        self.pid_dir.mkdir(parents=True, exist_ok=True)
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self._log_handles: dict[str, object] = {}

    def _pidfile(self, name: str) -> Path:
        return self.pid_dir / f"{name}.pid"

    def _logfile(self, name: str) -> Path:
        return self.log_dir / f"{name}.log"

    # ------------------------------------------------------------- signal
    @staticmethod
    def _pid_alive(pid: int) -> bool:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        except OSError as e:
            return e.errno != errno.ESRCH
        return True

    def _read_pid(self, name: str) -> int | None:
        p = self._pidfile(name)
        if not p.exists():
            return None
        try:
            raw = p.read_text().strip()
            pid = int(raw) if raw else -1
        except (ValueError, OSError):
            return None
        if pid <= 0 or not self._pid_alive(pid):
            p.unlink(missing_ok=True)
            return None
        return pid

    def is_running(self, name: str) -> bool:
        return self._read_pid(name) is not None

    def is_paused(self, name: str) -> bool:
        """A SIGSTOPed process is alive but its state is T (stopped)."""
        pid = self._read_pid(name)
        if pid is None:
            return False
        try:
            state = Path(f"/proc/{pid}/stat").read_text().split()[2]
        except (OSError, IndexError):
            return False
        return state in ("T", "t")

    # -------------------------------------------------------------- spawn
    @staticmethod
    def _port_in_use(port: int) -> bool:
        import socket
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(0.3)
            return s.connect_ex(("127.0.0.1", port)) == 0

    def start(self, name: str, wait_health: float = 8.0) -> None:
        if self._read_pid(name) is not None:
            return
        cfg = self.services[name]
        if self._port_in_use(cfg.port) and not self._http_up(cfg.port, timeout=0.5):
            # Something foreign holds the port: fail loudly instead of
            # silently spawning a service that cannot bind.
            raise ServiceProcessError(
                f"port {cfg.port} for service {name!r} is already in use by a "
                f"process outside this run group"
            )
        deps = ",".join(
            f"127.0.0.1:{self.services[d].port}" for d in cfg.deps
        )
        env = {
            **os.environ,
            "SERVICE_NAME": name,
            "SERVICE_PORT": str(cfg.port),
            "SERVICE_DEPS": deps,
            "SERVICE_PIDFILE": str(self._pidfile(name)),
        }
        log = open(self._logfile(name), "ab")
        self._log_handles[name] = log
        subprocess.Popen(
            [sys.executable, SERVICE_ENTRY],
            env=env,
            stdout=log,
            stderr=log,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
            close_fds=True,
        )
        deadline = time.time() + wait_health
        while time.time() < deadline:
            if self._read_pid(name) is not None and self._http_up(cfg.port):
                return
            time.sleep(0.1)
        raise ServiceProcessError(f"service {name!r} did not become healthy")

    def stop(self, name: str) -> None:
        pid = self._read_pid(name)
        if pid is None:
            # Stale pidfile path with no live pid: drop it and move on.
            self._pidfile(name).unlink(missing_ok=True)
            return
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            self._pidfile(name).unlink(missing_ok=True)
            return
        deadline = time.time() + 5.0
        while time.time() < deadline:
            if not self._pid_alive(pid):
                break
            time.sleep(0.1)
        else:
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            deadline = time.time() + 3.0
            while time.time() < deadline and self._pid_alive(pid):
                time.sleep(0.1)
        # Only remove the pidfile once the process is actually gone. The
        # service also unlinks it on exit; this is the safety net for SIGKILL.
        if not self._pid_alive(pid):
            self._pidfile(name).unlink(missing_ok=True)
        handle = self._log_handles.pop(name, None)
        if handle is not None:
            handle.close()

    def pause(self, name: str) -> None:
        pid = self._read_pid(name)
        if pid is not None:
            os.kill(pid, signal.SIGSTOP)

    def resume(self, name: str) -> None:
        pid = self._read_pid(name)
        if pid is not None:
            os.kill(pid, signal.SIGCONT)

    # ---------------------------------------------------------------- http
    @staticmethod
    def _http_up(port: int, timeout: float = 0.8) -> bool:
        try:
            with urllib.request.urlopen(
                f"http://127.0.0.1:{port}/health", timeout=timeout
            ) as r:
                return r.status == 200
        except (urllib.error.URLError, OSError, TimeoutError):
            return False

    # ------------------------------------------------------------ topology
    def startup_order(self) -> list[str]:
        """Kahn's algorithm: dependencies before dependents."""
        indeg = {n: len(s.deps) for n, s in self.services.items()}
        dependents: dict[str, list[str]] = {n: [] for n in self.services}
        for n, s in self.services.items():
            for d in s.deps:
                dependents[d].append(n)
        ready = sorted(n for n, d in indeg.items() if d == 0)
        order: list[str] = []
        while ready:
            n = ready.pop(0)
            order.append(n)
            for m in dependents[n]:
                indeg[m] -= 1
                if indeg[m] == 0:
                    ready.append(m)
            ready.sort()
        if len(order) != len(self.services):
            raise ValueError("dependency cycle in service topology")
        return order

    def teardown_order(self) -> list[str]:
        """Reverse of startup: dependents before dependencies."""
        return list(reversed(self.startup_order()))

    # --------------------------------------------------------- convenience
    def start_all(self) -> None:
        for name in self.startup_order():
            self.start(name)

    def stop_all(self) -> None:
        for name in self.teardown_order():
            self.stop(name)
