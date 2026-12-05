"""Plan / action / gate data model. Plans are JSON (no third-party deps)."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class ServiceConfig:
    name: str
    port: int
    deps: list[str] = field(default_factory=list)


@dataclass
class ActionSpec:
    """A single disturbance verb.

    Supported types:
      latency        - set per-request artificial delay (ms) on target
      process_stop   - SIGTERM the target process
      process_start  - respawn the target process
      process_pause  - SIGSTOP the target process (alive but unresponsive)
      process_resume - SIGCONT the target process
    """

    type: str
    target: str
    ms: int | None = None

    def key(self) -> str:
        return f"{self.type}:{self.target}"

    def to_dict(self) -> dict:
        d = {"type": self.type, "target": self.target}
        if self.ms is not None:
            d["ms"] = self.ms
        return d

    @classmethod
    def from_dict(cls, d: dict) -> "ActionSpec":
        return cls(type=d["type"], target=d["target"], ms=d.get("ms"))


@dataclass
class GateCheck:
    target: str
    expect_status: int = 200          # 0 == connection failure / timeout
    max_latency_ms: float | None = None
    probes: int = 3
    timeout_s: float = 5.0           # short for expect_status=0 down-checks


@dataclass
class GateConfig:
    timeout_s: float = 15.0
    interval_s: float = 0.5
    checks: list[GateCheck] = field(default_factory=list)


@dataclass
class Phase:
    name: str
    actions: list[ActionSpec]
    gate: GateConfig | None


@dataclass
class Plan:
    name: str
    run_dir: str
    services: list[ServiceConfig]
    phases: list[Phase]
    rollback_strategy: str = "unified"

    def service(self, name: str) -> ServiceConfig:
        for s in self.services:
            if s.name == name:
                return s
        raise KeyError(f"unknown service {name!r}")


def load_plan(path: str | Path) -> Plan:
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    services = [
        ServiceConfig(name=s["name"], port=int(s["port"]), deps=list(s.get("deps", [])))
        for s in raw["services"]
    ]
    phases = []
    for p in raw["phases"]:
        gate = None
        if p.get("gate"):
            g = p["gate"]
            gate = GateConfig(
                timeout_s=float(g.get("timeout_s", 15.0)),
                interval_s=float(g.get("interval_s", 0.5)),
                checks=[
                    GateCheck(
                        target=c["target"],
                        expect_status=int(c.get("expect_status", 200)),
                        max_latency_ms=(
                            float(c["max_latency_ms"])
                            if c.get("max_latency_ms") is not None else None
                        ),
                        probes=int(c.get("probes", 3)),
                        timeout_s=float(c.get("timeout_s", 5.0)),
                    )
                    for c in g.get("checks", [])
                ],
            )
        phases.append(
            Phase(
                name=p["name"],
                actions=[ActionSpec.from_dict(a) for a in p.get("actions", [])],
                gate=gate,
            )
        )
    return Plan(
        name=raw["name"],
        run_dir=raw["run_dir"],
        services=services,
        phases=phases,
        rollback_strategy=raw.get("rollback_strategy", "unified"),
    )
