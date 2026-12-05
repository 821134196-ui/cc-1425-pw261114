#!/usr/bin/env python3
"""Benchmark stepwise (one-inverse-per-step) vs unified (dependency-ordered
minimum-set) rollback.

For each plan we:
  1. drive the disturbance to its final state,
  2. snapshot the disturbance as a list of ActionSpecs,
  3. for every repetition: restore the snapshot, then time one strategy.

Metrics: wall-clock duration, attempted / effective / no-op calls and the
redundant-call ratio. Both strategies must end in a verified-clean state.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from drillctl.actions import ActionEngine  # noqa: E402
from drillctl.controller import Controller  # noqa: E402
from drillctl.model import ActionSpec, load_plan  # noqa: E402
from drillctl.recovery import stepwise_undo, unified_recovery  # noqa: E402


def _fresh(plan_path: str, tag: str) -> Controller:
    plan = load_plan(plan_path)
    run_dir = Path(plan.run_dir).parent / f"bench_{tag}_{int(time.time()*1000)}"
    ctl = Controller(plan_path, run_dir=str(run_dir))
    ctl.group.start_all()
    ctl.state = {"plan": plan_path, "status": "running",
                 "phase_index": -1, "actions": [], "events": 0}
    ctl.journal.append({"type": "run_started", "plan": plan_path,
                        "plan_name": plan.name, "services": list(ctl.group.services)})
    ctl.journal.save_state(ctl.state)
    return ctl


def _disturb(ctl: Controller) -> None:
    for phase in ctl.plan.phases:
        for spec in phase.actions:
            ctl._apply_with_journal(spec, phase.name)
        if phase.gate is not None:
            from drillctl.health import evaluate_gate
            evaluate_gate(ctl.plan, ctl.group, phase.gate, phase.name)


def _snapshot(ctl: Controller) -> list[ActionSpec]:
    return ctl.engine.observed_disturbance()


def _restore(ctl: Controller, snapshot: list[ActionSpec]) -> None:
    for spec in snapshot:
        ctl.engine.apply(spec)


def run(plan_path: str, repetitions: int) -> dict:
    out = {"plan": plan_path, "repetitions": repetitions, "strategies": {}}
    seed = _fresh(plan_path, "seed")
    try:
        _disturb(seed)
        # Snapshot and history are plain data — capture them, then release the
        # ports so each timed round gets a clean group on the same ports.
        snapshot = _snapshot(seed)
        history = list(seed.state["actions"])
        seed.group.stop_all()
        out["final_disturbance"] = [a.key() for a in snapshot]
        out["recorded_actions"] = len(history)

        for strategy in ("stepwise", "unified"):
            rounds = []
            for i in range(repetitions):
                ctl = _fresh(plan_path, strategy)
                try:
                    _restore(ctl, snapshot)
                    assert ctl.engine.observed_disturbance(), "snapshot restore failed"
                    if strategy == "stepwise":
                        result = stepwise_undo(ctl.engine, ctl.group, history)
                    else:
                        result = unified_recovery(ctl.engine, ctl.group)
                    assert result.verified_clean, f"{strategy} did not verify clean"
                    rounds.append(result.as_dict())
                finally:
                    ctl.group.stop_all()
            out["strategies"][strategy] = {
                "durations_s": [r["duration_s"] for r in rounds],
                "duration_median_s": round(
                    statistics.median(r["duration_s"] for r in rounds), 4),
                "attempted_per_run": rounds[0]["actions_attempted"],
                "effective_per_run": rounds[0]["actions_effective"],
                "noop_per_run": rounds[0]["actions_noop"],
                "redundant_ratio": rounds[0]["redundant_ratio"],
                "observed_first": rounds[0]["observed_disturbance"],
                "detail_first_run": rounds[0]["detail"],
            }
        s = out["strategies"]["stepwise"]
        u = out["strategies"]["unified"]
        out["comparison"] = {
            "attempted_calls": f"{s['attempted_per_run']} vs {u['attempted_per_run']}",
            "noop_calls": f"{s['noop_per_run']} vs {u['noop_per_run']}",
            "median_duration_s": f"{s['duration_median_s']} vs {u['duration_median_s']}",
            "speedup_x": round(
                s["duration_median_s"] / u["duration_median_s"], 2)
            if u["duration_median_s"] else None,
        }
    finally:
        seed.cleanup()
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--plans", nargs="+",
                    default=["plans/full_drill.json", "plans/churn_drill.json"])
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--out", default="reports/rollback_benchmark.json")
    args = ap.parse_args()

    report = []
    for plan_path in args.plans:
        print(f"=== benchmarking {plan_path} ===", flush=True)
        report.append(run(plan_path, args.reps))
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(report, indent=2, ensure_ascii=False))
    print(f"\nreport written to {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
