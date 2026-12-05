"""drillctl command line.

  up            start the service group
  run           execute a drill plan (phases + gates)
  status        journal state vs observed ground truth
  reconcile     compare desired/observed, show adopt/drift + decision
  resume        reconcile, then continue (or roll back if aborted/rolling)
  rollback      stepwise | unified recovery
  down          stop services, keep journal
  clean         stop services, delete all run artifacts
"""

from __future__ import annotations

import argparse
import json
import sys

from .controller import Controller
from .recovery import RollbackResult


def _print(obj) -> None:
    print(json.dumps(obj, indent=2, ensure_ascii=False, default=str))


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="drillctl", description=__doc__)
    p.add_argument("plan", help="path to drill plan JSON")
    p.add_argument("--run-dir", help="override plan run_dir")
    p.add_argument("--crash-after",
                   help="simulate executor death: '<action_key>@before|after', "
                        "e.g. latency:app@after")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("up")
    sub.add_parser("run")

    sub.add_parser("status")
    sub.add_parser("reconcile")

    r = sub.add_parser("resume")
    r.add_argument("--abort", action="store_true",
                   help="do not continue; roll back from observed state")
    r.add_argument("--strategy", choices=["stepwise", "unified"])

    rb = sub.add_parser("rollback")
    rb.add_argument("strategy", choices=["stepwise", "unified"])

    sub.add_parser("down")
    sub.add_parser("clean")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    ctl = Controller(args.plan, run_dir=args.run_dir, crash_after=args.crash_after)

    try:
        if args.cmd == "up":
            ctl.group.start_all()
            _print({"started": ctl.group.startup_order()})
        elif args.cmd == "run":
            _print(ctl.run())
        elif args.cmd == "status":
            _print(ctl.status())
        elif args.cmd == "reconcile":
            _print(ctl.reconcile())
        elif args.cmd == "resume":
            _print(ctl.resume(abort=args.abort, strategy=args.strategy))
        elif args.cmd == "rollback":
            result: RollbackResult = ctl.rollback(args.strategy)
            _print(result.as_dict())
        elif args.cmd == "down":
            for n in ctl.group.teardown_order():
                ctl.group.stop(n)
            _print({"stopped": ctl.group.teardown_order()})
        elif args.cmd == "clean":
            _print(ctl.cleanup())
    except Exception as exc:  # surface a clean JSON error, keep journal intact
        _print({"error": type(exc).__name__, "message": str(exc)})
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
