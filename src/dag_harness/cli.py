from __future__ import annotations

import argparse
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

from .examples import (
    CONVERGENCE_SCENARIOS,
    DATA_SCENARIOS,
    DEVICE_SCENARIOS,
    RELEASE_SCENARIOS,
    build_convergence_runner,
    build_data_runner,
    build_device_runner,
    build_release_runner,
)
from .models import Outcome
from .runner import GraphRunner

EXAMPLES: dict[str, tuple[Callable[[], GraphRunner], dict[str, dict[str, Any]], str]] = {
    "device": (build_device_runner, DEVICE_SCENARIOS, "upgrade"),
    "release": (build_release_runner, RELEASE_SCENARIOS, "advisory"),
    "data": (build_data_runner, DATA_SCENARIOS, "drift"),
    "convergence": (build_convergence_runner, CONVERGENCE_SCENARIOS, "healed"),
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="dag-harness",
        description="Run example graphlib-based DAG test pipelines.",
    )
    parser.add_argument(
        "--list",
        action="store_true",
        help="List available examples and scenarios and exit",
    )
    parser.add_argument(
        "--example",
        choices=sorted(EXAMPLES),
        default="device",
        help="Example pipeline to run (default: device)",
    )
    parser.add_argument(
        "--scenario",
        default=None,
        help="Preset scenario for the selected example (defaults to each example's showcase scenario)",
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
    parser.add_argument(
        "--artifacts",
        type=Path,
        default=None,
        help="Optional directory to persist each step's JSON payload (<step_id>.json)",
    )
    parser.add_argument(
        "--graph",
        action="store_true",
        help="Render the DAG topology for the selected example to the terminal and exit",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="emit_json",
        help="Emit the final RunReport as JSON to stdout",
    )
    args = parser.parse_args(argv)

    if args.list:
        for name in sorted(EXAMPLES):
            _, scenarios, default_sc = EXAMPLES[name]
            sc_list = ", ".join(
                f"{k}*" if k == default_sc else k for k in sorted(scenarios)
            )
            print(f"  {name:<12} scenarios: {sc_list}")
        return 0

    builder, scenarios, default_scenario = EXAMPLES[args.example]
    runner = builder()
    if args.graph:
        print(runner.render_graph())
        return 0

    scenario_name = args.scenario or default_scenario
    if scenario_name not in scenarios:
        valid = ", ".join(sorted(scenarios))
        parser.error(
            f"unknown scenario {scenario_name!r} for example {args.example!r} (choose from: {valid})"
        )

    report = runner.run(
        params=scenarios[scenario_name],
        max_workers=args.workers,
        trace_path=args.trace,
        artifact_dir=args.artifacts,
    )

    if args.emit_json:
        print(report.to_json(indent=2))
    else:
        print(
            f"Example: {args.example} | Scenario: {scenario_name} | "
            f"Overall: {report.overall_outcome.value.upper()}"
        )
        print("-" * 82)
        for sid in report.execution_order:
            res = report.results[sid]
            print(f"  {sid:<22} {res.outcome.value.upper():<8} {res.summary}")
        print("-" * 82)

    if report.overall_outcome in (Outcome.FAIL, Outcome.ERROR):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
