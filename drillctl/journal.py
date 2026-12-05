"""Append-only JSONL journal with an atomic snapshot.

Every state change is:
  1. appended to journal.log (fsynced)
  2. reflected in state.json, replaced atomically (tmp + rename)

If the snapshot is lost or torn, state is rebuilt by replaying the log.
A crash between a driver call and its journal entry is expected: the
controller reconciles observed reality against whatever made it to disk.
"""

from __future__ import annotations

import json
import os
import tempfile
import time
from pathlib import Path


class Journal:
    def __init__(self, run_dir: str | Path):
        self.dir = Path(run_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.log_path = self.dir / "journal.log"
        self.state_path = self.dir / "state.json"

    # ------------------------------------------------------------------ io
    def append(self, event: dict) -> dict:
        event = {"ts": round(time.time(), 6), **event}
        with open(self.log_path, "a", encoding="utf-8") as f:
            f.write(json.dumps(event, ensure_ascii=False) + "\n")
            f.flush()
            os.fsync(f.fileno())
        return event

    def _atomic_write_state(self, state: dict) -> None:
        fd, tmp = tempfile.mkstemp(prefix=".state.", dir=self.dir)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(state, f, ensure_ascii=False, indent=2)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self.state_path)
        except BaseException:
            Path(tmp).unlink(missing_ok=True)
            raise

    def save_state(self, state: dict) -> None:
        self._atomic_write_state(state)

    def _journal_len(self) -> int:
        if not self.log_path.exists():
            return 0
        with open(self.log_path, "r", encoding="utf-8") as f:
            return sum(1 for line in f if line.strip())

    def load_state(self) -> dict | None:
        if self.state_path.exists():
            try:
                state = json.loads(self.state_path.read_text(encoding="utf-8"))
            except (json.JSONDecodeError, OSError):
                state = None
            if state is not None:
                # The snapshot is only rewritten on save_state, but events are
                # appended continuously. Re-derive the authoritative counter
                # from the WAL so a snapshot never reports a stale count.
                state["events"] = self._journal_len()
                return state
        return self.replay()

    def replay(self) -> dict | None:
        """Rebuild state from JSONL events. Returns None for a fresh dir."""
        if not self.log_path.exists():
            return None
        state: dict | None = None
        for line in self.log_path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            ev = json.loads(line)
            state = self._fold(state, ev)
        if state is not None:
            self._atomic_write_state(state)
        return state

    @staticmethod
    def _fold(state: dict | None, ev: dict) -> dict:
        t = ev["type"]
        if t == "run_started":
            state = {
                "plan": ev["plan"],
                "status": "running",
                "phase_index": -1,
                "actions": [],
                "events": 0,
            }
        assert state is not None, "journal events before run_started"
        state["events"] += 1
        if t in ("action_applied", "action_reasserted", "action_adopted"):
            state["actions"].append(ev["record"])
        elif t == "phase_started":
            state["phase_index"] = ev["index"]
        elif t in ("phase_completed",):
            pass
        elif t == "run_completed":
            state["status"] = "completed"
        elif t == "rollback_started":
            state["status"] = "rolling_back"
        elif t == "rollback_completed":
            state["status"] = "rolled_back"
        elif t == "run_aborted":
            state["status"] = "aborted"
        elif t == "gate_failed":
            state["status"] = "rolling_back"
        return state
