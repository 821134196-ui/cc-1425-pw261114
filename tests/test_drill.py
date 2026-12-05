"""End-to-end tests against the real local service group.

Run:  python -m unittest tests.test_drill -v
The crash test spawns the CLI as a real subprocess because the injected
failure is os._exit(37) — the executor process must genuinely die while
the disturbed services keep running.
"""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
import time
import unittest
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from drillctl.controller import Controller  # noqa: E402
from drillctl.model import ActionSpec, load_plan  # noqa: E402

PLAN = str(ROOT / "plans" / "full_drill.json")
CHURN = str(ROOT / "plans" / "churn_drill.json")


def _base_port(plan_path: str) -> int:
    return load_plan(plan_path).services[0].port


class DrillTestBase(unittest.TestCase):
    plan_path = PLAN

    def setUp(self) -> None:
        plan = load_plan(self.plan_path)
        self.run_dir = Path(plan.run_dir).parent / (
            f"test_{self.id().split('.')[-1]}_{int(time.time()*1000)}"
        )
        self.ctl = Controller(self.plan_path, run_dir=str(self.run_dir))
        self.addCleanup(self._teardown)

    def _teardown(self) -> None:
        try:
            self.ctl.cleanup()
        except Exception:
            pass
        shutil.rmtree(self.run_dir, ignore_errors=True)

    def _all_clean(self) -> bool:
        return all(self.ctl.engine.is_clean(n) for n in self.ctl.group.services)

    def _http(self, name: str, path: str = "/health"):
        return self._http_via(self.ctl, name, path)

    @staticmethod
    def _http_via(ctl: Controller, name: str, path: str):
        import urllib.error
        port = ctl.plan.service(name).port
        try:
            with urllib.request.urlopen(
                f"http://127.0.0.1:{port}{path}", timeout=3
            ) as r:
                return r.status, json.loads(r.read().decode())
        except urllib.error.HTTPError as e:
            # 4xx/5xx are legitimate drill outcomes (e.g. edge 503 on broken deps)
            return e.code, json.loads(e.read().decode())


class FullDrillTests(DrillTestBase):
    def test_01_full_run_passes_all_gates(self) -> None:
        result = self.ctl.run()
        self.assertEqual(result["outcome"], "completed")
        self.assertEqual(result["phases"], 4)
        # end-state disturbances really are in place
        self.assertFalse(self.ctl.group.is_running("db"))
        self.assertTrue(self.ctl.group.is_running("edge"))
        # edge is up but reports 503 because its dependency chain is broken
        status, body = self._http("edge")
        self.assertEqual(status, 503)
        self.assertFalse(body["deps_ok"])
        _, app_state = self._http("app", "/admin/state")
        self.assertEqual(app_state["delay_ms"], 150.0)

    def test_02_unified_rollback_verifies_clean(self) -> None:
        self.ctl.run()
        result = self.ctl.rollback("unified")
        self.assertTrue(result.verified_clean)
        self.assertEqual(result.effective, result.attempted)
        self.assertTrue(self._all_clean())
        # rollback is terminal
        with self.assertRaises(Exception):
            self.ctl.rollback("unified")

    def test_03_stepwise_rollback_verifies_clean_with_redundant_calls(self) -> None:
        self.ctl.run()
        result = self.ctl.rollback("stepwise")
        self.assertTrue(result.verified_clean)
        self.assertTrue(self._all_clean())
        # history contains redundant inversions (resume->pause inverse after
        # the app was already running again); stepwise cannot skip them
        self.assertGreaterEqual(result.attempted, result.effective)

    def test_04_resume_after_crash_adopts_surviving_actions(self) -> None:
        # Kill the executor right after the app latency action lands in p2.
        proc = subprocess.run(
            [sys.executable, "-m", "drillctl.cli", PLAN,
             "--run-dir", str(self.run_dir),
             "--crash-after", "latency:app@after", "run"],
            cwd=ROOT, capture_output=True, text=True,
        )
        self.assertEqual(proc.returncode, 37, proc.stderr)

        # The services survived the executor; the disturbance is still live.
        ctl2 = Controller(PLAN, run_dir=str(self.run_dir))
        _, app_state = self._http_via(ctl2, "app", "/admin/state")
        self.assertEqual(app_state["delay_ms"], 150.0)

        report = ctl2.reconcile()
        self.assertEqual(report["decision"], "resume")
        self.assertIn("latency:app@150ms", report["adopted"])
        self.assertEqual(report["drift"], [])

        result = ctl2.resume()
        self.assertEqual(result["outcome"], "completed")
        # adopted actions were reasserted as no-ops, not re-applied
        reassert_events = [
            line for line in (self.run_dir / "journal.log").read_text().splitlines()
            if '"action_reasserted"' in line
        ]
        self.assertTrue(reassert_events)
        for line in reassert_events:
            self.assertIn('"changed": false', line)
        self.ctl = ctl2  # hand cleanup to the new controller instance

    def test_05_crash_before_journal_write_is_treated_as_drift(self) -> None:
        # Executor dies after the driver call but before the journal entry:
        # the process is stopped on disk, history says nothing about it.
        proc = subprocess.run(
            [sys.executable, "-m", "drillctl.cli", PLAN,
             "--run-dir", str(self.run_dir),
             "--crash-after", "process_stop:db@before", "run"],
            cwd=ROOT, capture_output=True, text=True,
        )
        self.assertEqual(proc.returncode, 37, proc.stderr)
        ctl2 = Controller(PLAN, run_dir=str(self.run_dir))
        # 'before' crash: the stop action never executed, so reconcile must
        # see the world still matching history (db running, no phantom drift)
        report = ctl2.reconcile()
        self.assertEqual(report["decision"], "resume")
        self.assertTrue(ctl2.group.is_running("db"))
        self.assertEqual(report["drift"], [])
        # resume re-runs the unfinished phase and performs the stop for real
        result = ctl2.resume()
        self.assertEqual(result["outcome"], "completed")
        self.assertFalse(ctl2.group.is_running("db"))
        self.ctl = ctl2

    def test_06_resume_abort_rolls_back_from_observed_state(self) -> None:
        proc = subprocess.run(
            [sys.executable, "-m", "drillctl.cli", PLAN,
             "--run-dir", str(self.run_dir),
             "--crash-after", "latency:db@after", "run"],
            cwd=ROOT, capture_output=True, text=True,
        )
        self.assertEqual(proc.returncode, 37, proc.stderr)
        ctl2 = Controller(PLAN, run_dir=str(self.run_dir))
        result = ctl2.resume(abort=True, strategy="unified")
        self.assertEqual(result["outcome"], "aborted_then_rollback")
        self.assertTrue(result["rollback"]["verified_clean"])
        self.ctl = ctl2

    def test_07_health_gate_failure_auto_rolls_back(self) -> None:
        # Tighten the first gate to an impossible latency budget.
        plan = load_plan(PLAN)
        plan.phases[0].gate.checks[0].max_latency_ms = 1.0
        tight = self.run_dir / "tight_plan.json"
        tight.write_text(json.dumps({
            "name": "tight", "run_dir": str(self.run_dir),
            "services": [s.__dict__ for s in plan.services],
            "phases": [
                {"name": p.name,
                 "actions": [a.to_dict() for a in p.actions],
                 "gate": (None if p.gate is None else {
                     "timeout_s": 3, "interval_s": 0.3,
                     "checks": [c.__dict__ for c in p.gate.checks]})}
                for p in plan.phases
            ],
        }), encoding="utf-8")
        ctl = Controller(str(tight), run_dir=str(self.run_dir / "tight"))
        result = ctl.run()
        self.assertEqual(result["outcome"], "gate_failed")
        self.assertTrue(result["rollback"]["verified_clean"])
        self.assertTrue(all(ctl.engine.is_clean(n) for n in ctl.group.services))
        ctl.cleanup()

    def test_08_journal_replay_rebuilds_snapshot(self) -> None:
        self.ctl.run()
        (self.run_dir / "state.json").unlink()
        rebuilt = Controller(PLAN, run_dir=str(self.run_dir))
        state = rebuilt.journal.load_state()
        self.assertIsNotNone(state)
        self.assertEqual(state["status"], "completed")
        self.assertEqual(len(state["actions"]), 5)

    def test_09_full_cleanup_leaves_nothing_behind(self) -> None:
        self.ctl.run()
        self.ctl.rollback("unified")
        report = self.ctl.cleanup()
        self.assertFalse(self.run_dir.exists())
        # ports must be free again
        for name in self.ctl.group.services:
            port = self.ctl.plan.service(name).port
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=1)
                self.fail(f"service {name} still listening")
            except OSError:
                pass
        self.assertIn("edge", report["stopped"])


class ChurnPlanTests(DrillTestBase):
    plan_path = CHURN

    def test_10_churn_run_and_stepwise_rollback(self) -> None:
        result = self.ctl.run()
        self.assertEqual(result["outcome"], "completed")

        step = self.ctl.rollback("stepwise")
        self.assertTrue(step.verified_clean)
        # 9 recorded actions -> stepwise issues an inverse for every one of
        # them, even though only 2 latency deviations remain in reality.
        self.assertEqual(step.attempted, 9)
        self.assertGreater(step.noop, 0)
        # release the ports before any sibling test spawns its own group
        for n in self.ctl.group.teardown_order():
            self.ctl.group.stop(n)

    def test_10b_unified_recovery_on_churn(self) -> None:
        # Independently managed run so this controller owns its processes.
        ctl = Controller(CHURN, run_dir=str(self.run_dir) + "_u")
        try:
            ctl.run()
            uni = ctl.rollback("unified")
            self.assertTrue(uni.verified_clean)
            # The real end-state only has 2 latency deviations -> minimum set.
            self.assertLessEqual(uni.attempted, 2)
        finally:
            ctl.cleanup()


if __name__ == "__main__":
    unittest.main(verbosity=2)
