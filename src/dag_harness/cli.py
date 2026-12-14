from __future__ import annotations

import argparse
import json
import sys
from collections import defaultdict
from contextlib import AbstractContextManager, nullcontext, redirect_stdout
from importlib import import_module
from pathlib import Path
from typing import Any

from .models import Outcome, RunEvent, RunReport
from .runner import GraphRunner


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


def _print_summary(factory: str, report: RunReport) -> None:
    print(f"Factory: {factory} | Overall: {report.overall_outcome.value.upper()}")
    if report.artifact_dir is not None:
        print(f"Artifacts: {report.artifact_dir}")
    attempts_by_step: dict[str, list[RunEvent]] = defaultdict(list)
    for event in report.attempt_history or ():
        sid = event.step_path[0]
        if event.loop_iterations or report.results[sid].attempts > 1:
            attempts_by_step[sid].append(event)
    print("-" * 82)
    for sid in report.execution_order:
        res = report.results[sid]
        print(f"  {sid:<22} {res.outcome.value.upper():<8} {res.summary}")
        for event in attempts_by_step.get(sid, []):
            assert event.outcome is not None and event.duration_ms is not None
            location = "/".join(event.step_path)
            if event.loop_iterations:
                iterations = ".".join(map(str, event.loop_iterations))
                location += f" (loop {iterations})"
            print(
                f"    {location} attempt {event.attempt}: {event.outcome.value.upper()} "
                f"({event.duration_ms:.1f}ms) {event.summary}"
            )
    print("-" * 82)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="dag-harness",
        description="Run a DAG test suite from an importable Python factory.",
    )
    parser.add_argument("factory", metavar="MODULE:CALLABLE", help="Zero-argument GraphRunner factory")
    parser.add_argument("--params", type=Path, help="JSON object file with run parameters")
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
    args = parser.parse_args(argv)
    if args.workers < 1:
        parser.error("--workers must be >= 1")

    try:
        with _suite_output(args.emit_json):
            runner = _load_factory(args.factory)
    except Exception as exc:
        parser.error(f"could not load factory {args.factory!r}: {exc}")

    if args.graph:
        print(runner.render_graph())
        return 0

    try:
        params = _load_params(args.params) if args.params is not None else {}
    except (OSError, ValueError) as exc:
        parser.error(f"could not load parameters from {args.params}: {exc}")

    with _suite_output(args.emit_json):
        report = runner.run(
            params=params,
            max_workers=args.workers,
            trace_path=args.trace,
            artifact_dir=args.artifacts,
            include_attempts=args.attempts,
        )

    if args.emit_json:
        print(report.to_json(indent=2))
    else:
        _print_summary(args.factory, report)
        if args.graph_after:
            print(runner.render_graph(report))

    if report.overall_outcome in (Outcome.FAIL, Outcome.ERROR):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
