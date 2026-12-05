"""Disturbance drivers and observation of the target group.

Two dimensions per service:
  * latency   — app-level injected delay via the service admin API
                (a real tc/netem driver could implement the same interface;
                 this container has no CAP_NET_ADMIN, so app-level is used)
  * process   — running / stopped (SIGTERM+respawn) or paused (SIGSTOP)

Every driver call is idempotent: re-applying an already-effective action
is a no-op and reported as such, so reconcile-driven reassertion does not
inflate the "real action" count.
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.request

from .model import ActionSpec, Plan
from .services import ServiceGroup


class DriverError(RuntimeError):
    pass


class LatencyDriver:
    def __init__(self, plan: Plan):
        self._port = {s.name: s.port for s in plan.services}

    def _post(self, name: str, path: str, payload: dict) -> dict:
        req = urllib.request.Request(
            f"http://127.0.0.1:{self._port[name]}{path}",
            data=json.dumps(payload).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=3.0) as r:
            return json.loads(r.read().decode())

    def set_delay(self, name: str, ms: int, readiness_timeout: float = 6.0) -> bool:
        """Returns True if the value actually changed."""
        current = self.read_delay(name)
        if current is not None and abs(current - ms) < 0.5:
            return False
        # If the process was just respawned, wait until its admin API binds.
        deadline = time.time() + readiness_timeout
        while current is None and time.time() < deadline:
            time.sleep(0.1)
            current = self.read_delay(name)
        if current is None:
            raise DriverError(
                f"service {name!r} never became ready for latency injection"
            )
        self._post(name, "/admin/delay", {"ms": int(ms)})
        return True

    def reset(self, name: str, readiness_timeout: float = 6.0) -> bool:
        # A process that was just respawned may not accept admin calls yet;
        # wait for its state endpoint before attempting the reset.
        deadline = time.time() + readiness_timeout
        current = self.read_delay(name)
        while current is None and time.time() < deadline:
            time.sleep(0.1)
            current = self.read_delay(name)
        if current is None:
            raise DriverError(f"service {name!r} never became ready for delay reset")
        if current == 0:
            return False
        self._post(name, "/admin/reset", {})
        return True

    def read_delay(self, name: str) -> float | None:
        try:
            with urllib.request.urlopen(
                f"http://127.0.0.1:{self._port[name]}/admin/state", timeout=2.0
            ) as r:
                return float(json.loads(r.read().decode())["delay_ms"])
        except (urllib.error.URLError, OSError, TimeoutError):
            return None


class ActionEngine:
    """Applies ActionSpecs and observes the ground truth."""

    def __init__(self, plan: Plan, group: ServiceGroup):
        self.plan = plan
        self.group = group
        self.latency = LatencyDriver(plan)

    # ------------------------------------------------------------- apply
    def apply(self, spec: ActionSpec) -> bool:
        """Execute one action. Returns True if state actually changed."""
        t, target = spec.type, spec.target
        if target not in self.group.services:
            raise DriverError(f"unknown target {target!r}")

        if t == "latency":
            assert spec.ms is not None
            return self.latency.set_delay(target, spec.ms)
        if t == "process_stop":
            if not self.group.is_running(target):
                return False
            self.group.stop(target)
            return True
        if t == "process_start":
            if self.group.is_running(target) and not self.group.is_paused(target):
                return False
            if self.group.is_paused(target):
                self.group.resume(target)  # paused -> just continue it
                return True
            self.group.start(target)
            return True
        if t == "process_pause":
            if self.group.is_paused(target):
                return False
            self.group.pause(target)
            return True
        if t == "process_resume":
            if not self.group.is_paused(target):
                return False
            self.group.resume(target)
            return True
        raise DriverError(f"unknown action type {t!r}")

    # --------------------------------------------------------- observe
    def observe(self, name: str) -> dict:
        """Ground truth for one service, independent of the journal."""
        running = self.group.is_running(name)
        paused = self.group.is_paused(name) if running else False
        delay = self.latency.read_delay(name) if running and not paused else None
        return {"running": running, "paused": paused, "delay_ms": delay}

    def observed_disturbance(self) -> list[ActionSpec]:
        """Snapshot everything currently deviating from the clean baseline."""
        return self.disturbance_from_observation(self.snapshot())

    def snapshot(self) -> dict[str, dict]:
        """One concurrent observation pass over every service (ground truth).

        Probes are independent I/O and a latency-injected service makes each
        read wait out its own delay, so they run in parallel: the pass costs
        the slowest probe, not the sum. A stopped/paused service simply cannot
        answer, which observe() already reports as a degraded state.
        """
        from concurrent.futures import ThreadPoolExecutor

        names = list(self.group.services)
        with ThreadPoolExecutor(max_workers=max(1, len(names))) as pool:
            observations = list(pool.map(self.observe, names))
        return dict(zip(names, observations))

    @staticmethod
    def disturbance_from_observation(obs: dict[str, dict]) -> list[ActionSpec]:
        found: list[ActionSpec] = []
        for name, o in obs.items():
            if not o["running"]:
                found.append(ActionSpec("process_stop", name))
            elif o["paused"]:
                found.append(ActionSpec("process_pause", name))
            if o["delay_ms"] is not None and o["delay_ms"] > 0:
                found.append(ActionSpec("latency", name, ms=int(o["delay_ms"])))
        return found

    def baseline_specs(self, name: str) -> list[ActionSpec]:
        """Actions that restore one service to its clean state."""
        return self.baseline_specs_from_observation(name, self.observe(name))

    @staticmethod
    def baseline_specs_from_observation(name: str, obs: dict) -> list[ActionSpec]:
        """Same as baseline_specs but reuses an existing observation snapshot."""
        specs: list[ActionSpec] = []
        if not obs["running"]:
            specs.append(ActionSpec("process_start", name))
        elif obs["paused"]:
            specs.append(ActionSpec("process_resume", name))
        if obs["delay_ms"] is not None and obs["delay_ms"] > 0:
            specs.append(ActionSpec("latency", name, ms=0))
        return specs

    def is_clean(self, name: str) -> bool:
        obs = self.observe(name)
        return (
            obs["running"]
            and not obs["paused"]
            and (obs["delay_ms"] in (None, 0))
        )

    def wait_settled(self, names: list[str], timeout: float = 6.0) -> None:
        """Give stopped/paused services a moment to finish state transitions."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            if all(self.group.is_running(n) for n in names):
                return
            time.sleep(0.1)
