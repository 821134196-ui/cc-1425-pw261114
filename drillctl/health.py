"""Health probes and phased health gates."""

from __future__ import annotations

import time
import urllib.error
import urllib.request

from .model import GateCheck, GateConfig, Plan
from .services import ServiceGroup


class ProbeResult:
    def __init__(self, status: int, latency_ms: float, error: str | None = None):
        self.status = status
        self.latency_ms = latency_ms
        self.error = error

    @property
    def ok(self) -> bool:
        return self.error is None

    def passes(self, check: GateCheck) -> bool:
        # expect_status == 0 means "unreachable": a timeout or connection
        # error is the *correct* outcome, not a probe failure.
        if check.expect_status == 0:
            if self.ok:
                return False  # service answered when it should have been down
            return self.latency_ms <= (check.max_latency_ms or float("inf"))
        if not self.ok or self.status != check.expect_status:
            return False
        if check.max_latency_ms is not None and self.latency_ms > check.max_latency_ms:
            return False
        return True

    def __repr__(self) -> str:
        if self.ok:
            return f"ProbeResult(status={self.status}, latency_ms={self.latency_ms:.1f})"
        return f"ProbeResult(UNREACHABLE: {self.error})"


def probe(group: ServiceGroup, target: str, timeout: float = 4.0) -> ProbeResult:
    port = group.services[target].port
    url = f"http://127.0.0.1:{port}/health"
    start = time.monotonic()
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            r.read()
            return ProbeResult(r.status, (time.monotonic() - start) * 1000.0)
    except urllib.error.HTTPError as e:
        # The server answered — an unhealthy status is still an answer.
        return ProbeResult(e.code, (time.monotonic() - start) * 1000.0)
    except (urllib.error.URLError, OSError, TimeoutError) as e:
        return ProbeResult(0, (time.monotonic() - start) * 1000.0, error=str(e))


def _check_once(group: ServiceGroup, check: GateCheck) -> tuple[bool, list[ProbeResult]]:
    # A dependent service answers 503 only after its own dependency call
    # times out (~2s per level), so the probe timeout must comfortably exceed
    # that or a correct 503 gets misread as an unreachable status 0.
    results = [probe(group, check.target, timeout=check.timeout_s)
               for _ in range(max(1, check.probes))]
    return all(r.passes(check) for r in results), results


class GateFailure(RuntimeError):
    def __init__(self, phase: str, detail: str):
        super().__init__(f"health gate failed in phase {phase!r}: {detail}")
        self.phase = phase
        self.detail = detail


def evaluate_gate(
    plan: Plan, group: ServiceGroup, gate: GateConfig, phase_name: str
) -> dict:
    """Poll until every check passes for a full probe round, or time out."""
    log: list[dict] = []
    deadline = time.monotonic() + gate.timeout_s
    attempt = 0
    while time.monotonic() < deadline:
        attempt += 1
        round_ok = True
        round_detail = []
        for check in gate.checks:
            ok, results = _check_once(group, check)
            round_detail.append({
                "target": check.target,
                "expect": check.expect_status,
                "ok": ok,
                "results": [
                    {
                        "status": r.status,
                        "latency_ms": round(r.latency_ms, 2),
                        "error": r.error,
                    }
                    for r in results
                ],
            })
            if not ok:
                round_ok = False
        log.append({"attempt": attempt, "rounds": round_detail})
        if round_ok:
            return {"passed": True, "attempts": attempt, "log": log}
        time.sleep(gate.interval_s)
    failing = [
        f"{d['target']} (want {d['expect']}, got {d['results'][-1]})"
        for d in round_detail
        if not d["ok"]
    ]
    raise GateFailure(phase_name, "; ".join(failing))
