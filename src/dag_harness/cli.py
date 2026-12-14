from __future__ import annotations

import argparse
import json
import sys
from collections import defaultdict
from collections.abc import Callable
from contextlib import AbstractContextManager, nullcontext, redirect_stdout
from importlib import import_module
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
from .models import Outcome, RunEvent
from .runner import GraphRunner

EXAMPLES: dict[str, tuple[Callable[[], GraphRunner], dict[str, dict[str, Any]], str]] = {
    "device": (build_device_runner, DEVICE_SCENARIOS, "upgrade"),
    "release": (build_release_runner, RELEASE_SCENARIOS, "advisory"),
    "data": (build_data_runner, DATA_SCENARIOS, "drift"),
    "convergence": (build_convergence_runner, CONVERGENCE_SCENARIOS, "healed"),
}


def _load_factory(reference: str) -> GraphRunner:
    module, separator, name = reference.partition(":")
    if (
        not separator
        or not all(part.isidentifier() for part in module.split("."))
        or not name.isidentifier()
    ):
        raise ValueError("expected MODULE:CALLABLE")
    factory = getattr(import_module(module), name)
    if not callable(factory):
        raise TypeError(f"{name!r} is not callable")
    runner = factory()
    if not isinstance(runner, GraphRunner):
        raise TypeError("factory must return a GraphRunner")
    return runner


def _load_params(path: Path) -> dict[str, Any]:
    params = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(params, dict):
        raise ValueError("expected a JSON object")
    return params


def _suite_output(emit_json: bool) -> AbstractContextManager[object]:
    return redirect_stdout(sys.stderr) if emit_json else nullcontext()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="dag-harness",
        description="Run example and custom DAG test pipelines.",
    )
    parser.add_argument(
        "--list",
        action="store_true",
        help="List available examples and scenarios and exit",
    )
    source = parser.add_mutually_exclusive_group()
    source.add_argument(
        "--example",
        choices=sorted(EXAMPLES),
        help="Example pipeline to run (default: device)",
    )
    source.add_argument("--factory", metavar="MODULE:CALLABLE", help="Import a custom suite factory")
    parser.add_argument("--params", type=Path, help="JSON object file for a custom suite")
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
        help="Parent directory for this run's JSON artifacts",
    )
    output = parser.add_mutually_exclusive_group()
    output.add_argument(
        "--graph",
        action="store_true",
        help="Render the DAG topology and exit",
    )
    output.add_argument(
        "--graph-after", action="store_true", help="Render the graph with final outcomes after running"
    )
    output.add_argument(
        "--json",
        action="store_true",
        dest="emit_json",
        help="Emit the final RunReport as JSON to stdout",
    )
    parser.add_argument("--attempts", action="store_true", help="Include per-attempt diagnostics")
    parser.add_argument(
        "--context-scope", choices=("completed", "ancestors"), default="completed",
        help="Limit results to declared ancestors or preserve completed-batch visibility",
    )
    args = parser.parse_args(argv)

    if args.factory is not None and (args.list or args.scenario is not None):
        parser.error("--factory cannot be used with --list or --scenario")
    if args.params is not None and args.factory is None:
        parser.error("--params requires --factory")
    if args.workers < 1:
        parser.error("--workers must be >= 1")

    if args.list:
        for name in sorted(EXAMPLES):
            _, scenarios, default_sc = EXAMPLES[name]
            sc_list = ", ".join(
                f"{k}*" if k == default_sc else k for k in sorted(scenarios)
            )
            print(f"  {name:<12} scenarios: {sc_list}")
        return 0

    if args.factory is not None:
        try:
            with _suite_output(args.emit_json):
                runner = _load_factory(args.factory)
        except Exception as exc:
            parser.error(f"could not load factory {args.factory!r}: {exc}")
        params = {}
        if args.params is not None and not args.graph:
            try:
                params = _load_params(args.params)
            except (OSError, ValueError) as exc:
                parser.error(f"could not load parameters from {args.params}: {exc}")
        label = f"Factory: {args.factory}"
    else:
        example = args.example or "device"
        builder, scenarios, default_scenario = EXAMPLES[example]
        runner = builder()
        scenario_name = args.scenario or default_scenario
        if not args.graph and scenario_name not in scenarios:
            valid = ", ".join(sorted(scenarios))
            parser.error(
                f"unknown scenario {scenario_name!r} for example {example!r} (choose from: {valid})"
            )
        params = scenarios.get(scenario_name, {})
        label = f"Example: {example} | Scenario: {scenario_name}"

    if args.graph:
        print(runner.render_graph())
        return 0

    with _suite_output(args.emit_json):
        report = runner.run(
            params=params,
            max_workers=args.workers,
            trace_path=args.trace,
            artifact_dir=args.artifacts,
            context_scope=args.context_scope,
            include_attempts=args.attempts,
        )

    if args.emit_json:
        print(report.to_json(indent=2))
    else:
        print(f"{label} | Overall: {report.overall_outcome.value.upper()}")
        if report.artifact_dir is not None:
            print(f"Artifacts: {report.artifact_dir}")
        attempts_by_step: dict[str, list[RunEvent]] = defaultdict(list)
        history = report.attempt_history or ()
        retried = {
            (event.step_path, event.loop_iterations)
            for event in history
            if event.attempt is not None and event.attempt > 1
        }
        for event in history:
            if event.loop_iterations or (event.step_path, event.loop_iterations) in retried:
                attempts_by_step[event.step_path[0]].append(event)
        print("-" * 82)
        for sid in report.execution_order:
            res = report.results[sid]
            print(f"  {sid:<22} {res.outcome.value.upper():<8} {res.summary}")
            for event in attempts_by_step.get(sid, []):
                location = "/".join(event.step_path)
                if event.loop_iterations:
                    iterations = ".".join(map(str, event.loop_iterations))
                    location += f" (loop {iterations})"
                print(
                    f"    {location} attempt {event.attempt}: {event.outcome.value.upper()} "
                    f"({event.duration_ms:.1f}ms) {event.summary}"
                )
        print("-" * 82)
        if args.graph_after:
            print(runner.render_graph(report))

    if report.overall_outcome in (Outcome.FAIL, Outcome.ERROR):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
