"""Two rollback strategies with identical observable end states.

stepwise_undo  — invert every recorded action in LIFO order, one by one.
                 Mirrors how a naive executor backs out each drill step.
unified       — observe ground truth, compute the minimum set of actions
                 that reaches the clean baseline, order them by the service
                 dependency graph (dependents restored first), and apply
                 each at most once.

Both finish in the same verified-clean state; the difference is wall time
and how many calls are no-ops/redundant.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field

from .actions import ActionEngine
from .model import ActionSpec
from .services import ServiceGroup


def inverse(spec: ActionSpec) -> ActionSpec:
    if spec.type == "latency":
        return ActionSpec("latency", spec.target, ms=0)
    if spec.type == "process_stop":
        return ActionSpec("process_start", spec.target)
    if spec.type == "process_start":
        return ActionSpec("process_stop", spec.target)
    if spec.type == "process_pause":
        return ActionSpec("process_resume", spec.target)
    if spec.type == "process_resume":
        return ActionSpec("process_pause", spec.target)
    raise ValueError(f"no inverse for {spec.type}")


@dataclass
class RollbackResult:
    strategy: str
    duration_s: float = 0.0
    attempted: int = 0
    effective: int = 0
    noop: int = 0
    skipped: list[str] = field(default_factory=list)
    observed_disturbance: list[str] = field(default_factory=list)
    verified_clean: bool = False
    detail: list[str] = field(default_factory=list)

    def as_dict(self) -> dict:
        return {
            "strategy": self.strategy,
            "duration_s": round(self.duration_s, 4),
            "actions_attempted": self.attempted,
            "actions_effective": self.effective,
            "actions_noop": self.noop,
            "redundant_ratio": round(self.noop / self.attempted, 3) if self.attempted else 0.0,
            "skipped_noops": self.skipped,
            "observed_disturbance": self.observed_disturbance,
            "verified_clean": self.verified_clean,
            "detail": self.detail,
        }


def _verify_clean(engine: ActionEngine, group: ServiceGroup) -> bool:
    return all(engine.is_clean(n) for n in group.services)


def stepwise_undo(
    engine: ActionEngine,
    group: ServiceGroup,
    applied_records: list[dict],
) -> RollbackResult:
    """Replay history backwards: every past action gets its inverse call."""
    result = RollbackResult(strategy="stepwise")
    start = time.monotonic()
    for record in reversed(applied_records):
        spec = ActionSpec.from_dict(record["spec"])
        inv = inverse(spec)
        result.attempted += 1
        changed = engine.apply(inv)
        if changed:
            result.effective += 1
            result.detail.append(f"undo {spec.key()} -> {inv.key()} (effective)")
        else:
            result.noop += 1
            result.skipped.append(f"{inv.key()} (already at baseline)")
            result.detail.append(f"undo {spec.key()} -> {inv.key()} (NO-OP)")
    engine.wait_settled(list(group.services))
    result.verified_clean = _verify_clean(engine, group)
    result.duration_s = time.monotonic() - start
    return result


def unified_recovery(
    engine: ActionEngine,
    group: ServiceGroup,
) -> RollbackResult:
    """Observe -> minimal baseline plan -> dependency-ordered execution.

    Observation happens exactly once. A service carrying injected latency
    makes every admin read wait out that delay, so a second observation pass
    would silently double recovery time for no added information.
    """
    result = RollbackResult(strategy="unified")
    start = time.monotonic()

    snapshot = engine.snapshot()
    disturbance = engine.disturbance_from_observation(snapshot)
    result.observed_disturbance = [a.key() for a in disturbance]

    # Dependents first: an edge must be healthy before its traffic can
    # meaningfully re-hit the app/db layer during re-verification. Readiness
    # of a respawned process is handled inside the latency driver's reset().
    for name in group.teardown_order():
        for spec in engine.baseline_specs_from_observation(name, snapshot[name]):
            result.attempted += 1
            changed = engine.apply(spec)
            if changed:
                result.effective += 1
                result.detail.append(f"fix {spec.key()} (effective)")
            else:
                result.noop += 1
                result.skipped.append(f"{spec.key()} (idempotent no-op)")
                result.detail.append(f"fix {spec.key()} (NO-OP)")

    engine.wait_settled(list(group.services))
    result.verified_clean = _verify_clean(engine, group)
    result.duration_s = time.monotonic() - start
    return result
