from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Any

from .models import Outcome
from .sample import build_sample_runner

SCENARIOS: dict[str, dict[str, Any]] = {
    "happy": {"current_os": "2.0", "target_os": "2.0", "software_version": "1.4.0"},
    "upgrade": {"current_os": "1.8", "target_os": "2.0", "software_version": "1.4.0"},
    "downgrade": {
        "current_os": "2.2",
        "target_os": "2.0",
        "software_version": "1.4.0",
        "downgrade_fallback": True,
    },
    "info": {
        "current_os": "2.0",
        "target_os": "2.0",
        "software_version": "1.4.0",
        "simulate_info": True,
    },
    "fail": {
        "current_os": "1.8",
        "target_os": "2.0",
        "software_version": "1.4.0",
        "simulate_fail": True,
    },
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="dag-harness",
        description="Run the sample graphlib-based hardware/software DAG test pipeline.",
    )
    parser.add_argument(
        "--scenario",
        choices=sorted(SCENARIOS),
        default="upgrade",
        help="Preset scenario to simulate (default: upgrade)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=1,
        help="Max concurrent workers for independent stages (default: 1)",
    )
    parser.add_argument(
        "--trace",
        type=Path,
        default=None,
        help="Optional path to write per-step JSONL execution trace",
    )
    args = parser.parse_args(argv)

    runner = build_sample_runner()
    report = runner.run(
        params=SCENARIOS[args.scenario],
        max_workers=args.workers,
        trace_path=args.trace,
    )

    print(f"Scenario: {args.scenario} | Overall: {report.overall_outcome.value.upper()}")
    print("-" * 78)
    for sid in report.execution_order:
        res = report.results[sid]
        print(f"  {sid:<22} {res.outcome.value.upper():<8} {res.summary}")
    print("-" * 78)

    if report.overall_outcome in (Outcome.FAIL, Outcome.ERROR):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
