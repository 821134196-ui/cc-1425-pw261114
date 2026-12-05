"""Orchestration core: phased drill, health gates, crash handling, reconcile.

Restart contract
----------------
On startup the controller never trusts its snapshot blindly. It:
  1. loads the WAL-derived state,
  2. observes every service independently (admin API + pidfiles + /proc),
  3. compares observed reality against the desired state implied by the
     recorded action history,
  4. decides:
       status=running      -> resume: reassert history (idempotently),
                              continue at the next un-finished phase;
       status=rolling_back -> rollback from observed state;
       status=completed    -> report and exit;
       status=aborted      -> rollback from observed state.
Actions that survived the executor's death are *adopted*, not re-applied.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

from .actions import ActionEngine
from .health import GateFailure, evaluate_gate
from .journal import Journal
from .model import ActionSpec, Plan, load_plan
from .recovery import RollbackResult, stepwise_undo, unified_recovery
from .services import ServiceGroup


class ControllerError(RuntimeError):
    pass


def _record_key(record: dict) -> str:
    s = record["spec"]
    base = f"{s['type']}:{s['target']}"
    return base if s.get("ms") is None else f"{base}@{s['ms']}ms"


class Controller:
    def __init__(self, plan_path: str, run_dir: str | None = None,
                 crash_after: str | None = None):
        self.plan_path = plan_path
        self.plan: Plan = load_plan(plan_path)
        self.run_dir = Path(run_dir or self.plan.run_dir)
        self.journal = Journal(self.run_dir)
        self.group = ServiceGroup(self.plan.services, self.run_dir)
        self.engine = ActionEngine(self.plan, self.group)
        self.crash_after = self._parse_crash(crash_after)
        self._crash_used = False
        self.state: dict | None = None

    # ------------------------------------------------------------- crash
    @staticmethod
    def _parse_crash(spec: str | None) -> dict | None:
        if not spec:
            return None
        if "@" not in spec:
            raise ControllerError("--crash-after needs '<action_key>@<before|after>'")
        key, when = spec.rsplit("@", 1)
        if when not in ("before", "after"):
            raise ControllerError("crash timing must be 'before' or 'after'")
        return {"key": key, "when": when}

    def _maybe_crash(self, point: str, spec: ActionSpec) -> None:
        if not self.crash_after or self._crash_used:
            return
        if self.crash_after["key"] != spec.key() or self.crash_after["when"] != point:
            return
        self._crash_used = True
        self.journal.append({
            "type": "crash_pending",
            "at": f"{point}:{spec.key()}",
            "note": "executor exiting to simulate loss; target disturbance left in place",
        })
        sys.stderr.write(
            f"\n[CRASH-INJECTION] executor dying {point} {spec.key()}; "
            f"services keep running with disturbance intact\n"
        )
        sys.stderr.flush()
        os._exit(37)  # hard exit: no finally blocks, no atexit, no cleanup

    # ------------------------------------------------------------ helpers
    def _load(self) -> None:
        self.state = self.journal.load_state()

    def _next_record_id(self) -> int:
        assert self.state is not None
        return len(self.state["actions"]) + 1

    def _apply_with_journal(self, spec: ActionSpec, phase_name: str,
                            kind: str = "action_applied") -> None:
        self._maybe_crash("before", spec)
        changed = self.engine.apply(spec)
        record = {
            "id": self._next_record_id(),
            "phase": phase_name,
            "spec": spec.to_dict(),
            "changed": changed,
        }
        assert self.state is not None
        self.state["actions"].append(record)
        self.journal.append({"type": kind, "record": record})
        self.journal.save_state(self.state)
        self._maybe_crash("after", spec)

    # ---------------------------------------------------------------- run
    def run(self) -> dict:
        if self.journal.log_path.exists():
            raise ControllerError(
                f"{self.run_dir} already has a journal; use resume / rollback / clean"
            )
        self.group.start_all()
        self.state = {
            "plan": str(self.plan_path),
            "status": "running",
            "phase_index": -1,
            "actions": [],
            "events": 0,
        }
        self.journal.append({
            "type": "run_started",
            "plan": str(self.plan_path),
            "plan_name": self.plan.name,
            "services": list(self.group.services),
        })
        self.journal.save_state(self.state)
        return self._drive_phases()

    def _drive_phases(self, start_index: int = 0) -> dict:
        assert self.state is not None
        for index, phase in enumerate(self.plan.phases):
            if index < start_index:
                continue
            self.state["phase_index"] = index
            self.journal.append({"type": "phase_started", "index": index, "name": phase.name})
            self.journal.save_state(self.state)

            for spec in phase.actions:
                self._apply_with_journal(spec, phase.name)

            if phase.gate is not None:
                try:
                    gate = evaluate_gate(self.plan, self.group, phase.gate, phase.name)
                except GateFailure as fail:
                    self.journal.append({
                        "type": "gate_failed",
                        "phase": phase.name,
                        "detail": fail.detail,
                    })
                    self.journal.save_state(self.state)
                    result = self.rollback(self.plan.rollback_strategy)
                    return {"outcome": "gate_failed", "phase": phase.name,
                            "rollback": result.as_dict()}
                self.journal.append({
                    "type": "gate_passed",
                    "phase": phase.name,
                    "attempts": gate["attempts"],
                })
            self.journal.append({"type": "phase_completed", "index": index, "name": phase.name})
            self.journal.save_state(self.state)

        self.state["status"] = "completed"
        self.journal.append({"type": "run_completed"})
        self.journal.save_state(self.state)
        return {"outcome": "completed", "phases": len(self.plan.phases),
                "actions": len(self.state["actions"])}

    # ---------------------------------------------------------- reconcile
    def reconcile(self) -> dict:
        """Compare desired state (from history) with observed ground truth."""
        self._load()
        if self.state is None:
            return {"status": "fresh", "desired": [], "observed": [],
                    "adopted": [], "drift": [], "decision": "no_run_found"}

        desired: dict[str, dict] = {}
        for record in self.state["actions"]:
            s = record["spec"]
            if s["type"] == "latency":
                desired.setdefault(s["target"], {})["delay_ms"] = s["ms"]
            elif s["type"] == "process_stop":
                desired[s["target"]] = {**desired.get(s["target"], {}),
                                        "running": False, "paused": False}
            elif s["type"] == "process_start":
                desired[s["target"]] = {**desired.get(s["target"], {}),
                                        "running": True, "paused": False}
            elif s["type"] == "process_pause":
                desired[s["target"]] = {**desired.get(s["target"], {}),
                                        "running": True, "paused": True}
            elif s["type"] == "process_resume":
                desired[s["target"]] = {**desired.get(s["target"], {}),
                                        "running": True, "paused": False}

        observed = {n: self.engine.observe(n) for n in self.group.services}
        adopted: list[str] = []
        drift: list[str] = []
        for name, want in desired.items():
            got = observed.get(name, {"running": False, "paused": True, "delay_ms": None})

            # --- process dimension
            want_run = want.get("running", True)
            want_pause = want.get("paused", False)
            if not want_run:
                if not got["running"]:
                    adopted.append(f"process_stop:{name}")
                else:
                    drift.append(f"process_stop:{name} (wanted stopped, found running)")
            elif want_pause:
                if got["running"] and got["paused"]:
                    adopted.append(f"process_pause:{name}")
                elif got["running"]:
                    drift.append(f"process_pause:{name} (wanted paused, found running)")
                else:
                    drift.append(f"process:{name} (wanted paused, found stopped)")
            elif got["paused"]:
                drift.append(f"process:{name} (wanted running, found paused)")
            elif not got["running"]:
                drift.append(f"process:{name} (wanted running, found stopped)")

            # --- latency dimension (only observable while running & unpaused)
            want_delay = want.get("delay_ms")
            if want_delay is not None:
                if got["delay_ms"] is None:
                    drift.append(f"latency:{name} (wanted {want_delay}ms, unobservable)")
                elif abs(got["delay_ms"] - want_delay) < 0.5:
                    adopted.append(f"latency:{name}@{want_delay}ms")
                elif got["delay_ms"] == 0:
                    drift.append(f"latency:{name} (wanted {want_delay}ms, found baseline)")
                else:
                    drift.append(
                        f"latency:{name} (wanted {want_delay}ms, found {got['delay_ms']}ms)")

        # --- unjournaled disturbance: present in reality, absent from history.
        # Covers the crash window where the driver call landed but its journal
        # write did not.
        desired_names = set(desired)
        for spec in self.engine.observed_disturbance():
            if spec.target in desired_names:
                continue  # any mismatch on tracked services is reported above
            tag = (f"latency:{spec.target}@{spec.ms}ms"
                   if spec.type == "latency" else spec.key())
            drift.append(f"unjournaled:{tag}")

        status = self.state["status"]
        if status == "running":
            decision = "resume"
        elif status in ("rolling_back", "aborted"):
            decision = "rollback"
        else:
            decision = "report_only"
        return {
            "status": status,
            "phase_index": self.state["phase_index"],
            "desired": {k: v for k, v in desired.items()},
            "observed": observed,
            "adopted": adopted,
            "drift": drift,
            "decision": decision,
        }

    # ------------------------------------------------------------- resume
    def resume(self, abort: bool = False, strategy: str | None = None) -> dict:
        report = self.reconcile()
        if report["status"] == "fresh":
            raise ControllerError("no run found in run_dir; nothing to resume")
        if report["status"] == "completed":
            return {"outcome": "already_completed", "reconcile": report}

        if abort or report["decision"] == "rollback":
            return {"outcome": "aborted_then_rollback",
                    "reconcile": report,
                    "rollback": self.rollback(strategy or self.plan.rollback_strategy).as_dict()}

        # Reassert every historically desired action. Effective ones were
        # adopted and return no-op; only genuine drift costs a real call.
        self._load()
        assert self.state is not None
        seen: set[tuple] = set()
        reasserted = []
        for record in self.state["actions"]:
            spec = ActionSpec.from_dict(record["spec"])
            sig = tuple(sorted(spec.to_dict().items()))
            if sig in seen:
                continue
            seen.add(sig)
            self._apply_with_journal(spec, f"reassert:{record['phase']}",
                                     kind="action_reasserted")
            reasserted.append(spec.key())
        self.journal.append({"type": "reconciled",
                             "adopted": report["adopted"], "drift": report["drift"]})
        self.journal.save_state(self.state)

        # Resume from the phase that was in flight when the executor died.
        # phase_index points at the last phase_started event; that phase may
        # be only partially applied, so it must be re-entered rather than
        # skipped. All actions are idempotent, so re-applying the completed
        # prefix of the phase yields no-ops and lands the missing suffix.
        next_phase = self.state["phase_index"]
        if next_phase < 0:
            next_phase = 0
        drive = self._drive_phases(start_index=next_phase)
        drive["reconcile"] = {k: report[k] for k in ("adopted", "drift", "decision")}
        drive["reasserted"] = reasserted
        return drive

    # ------------------------------------------------------------ rollback
    def rollback(self, strategy: str = "unified") -> RollbackResult:
        self._load()
        if self.state is None:
            raise ControllerError("no run found; nothing to roll back")
        if self.state["status"] in ("rolled_back",):
            raise ControllerError("already rolled back and verified clean")
        self.journal.append({"type": "rollback_started", "strategy": strategy})
        self.state["status"] = "rolling_back"
        self.journal.save_state(self.state)

        if strategy == "stepwise":
            result = stepwise_undo(self.engine, self.group, self.state["actions"])
        elif strategy == "unified":
            result = unified_recovery(self.engine, self.group)
        else:
            raise ControllerError(f"unknown strategy {strategy!r}")

        self.journal.append({"type": "rollback_completed", "result": result.as_dict()})
        self.state["status"] = "rolled_back"
        self.journal.save_state(self.state)
        return result

    # -------------------------------------------------------------- status
    def status(self) -> dict:
        self._load()
        if self.state is None:
            return {"status": "fresh"}
        observed = {n: self.engine.observe(n) for n in self.group.services}
        return {
            "status": self.state["status"],
            "phase_index": self.state["phase_index"],
            "recorded_actions": [_record_key(r) for r in self.state["actions"]],
            "observed": observed,
            "all_clean": all(self.engine.is_clean(n) for n in self.group.services),
        }

    def cleanup(self) -> dict:
        """Tear services down and remove run artifacts."""
        names = list(self.group.services)
        running = [n for n in names if self.group.is_running(n)]
        for n in self.group.teardown_order():
            self.group.stop(n)
        removed = []
        if self.run_dir.exists():
            for p in sorted(self.run_dir.rglob("*"), reverse=True):
                if p.is_file() or p.is_symlink():
                    p.unlink()
                    removed.append(str(p))
            for p in sorted(self.run_dir.rglob("*"), reverse=True):
                if p.is_dir():
                    p.rmdir()
            try:
                self.run_dir.rmdir()
            except OSError:
                pass
        return {"stopped": running, "artifacts_removed": len(removed)}
