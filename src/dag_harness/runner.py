from __future__ import annotations

import json
import time
from collections.abc import Callable, Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor, as_completed
from graphlib import CycleError, TopologicalSorter
from pathlib import Path
from typing import Any

from .models import Outcome, RunContext, RunReport, Step, StepResult


class GraphError(ValueError):
    """Raised when the step graph is invalid (cycles, unknown deps, duplicates)."""


class GraphRunner:
    """Validates and executes a DAG of test Steps using stdlib graphlib."""

    def __init__(self, steps: Iterable[Step]) -> None:
        self._steps: dict[str, Step] = {}
        for step in steps:
            if not step.id or not step.id.strip():
                raise GraphError("Step id must be non-empty")
            if step.id in self._steps:
                raise GraphError(f"Duplicate step id: {step.id!r}")
            if step.max_attempts < 1:
                raise GraphError(f"Step {step.id!r}: max_attempts must be >= 1")
            self._steps[step.id] = step
        self.validate()

    def validate(self) -> None:
        """Fail fast on unknown dependencies or cycles before running any step."""
        for step in self._steps.values():
            for dep in step.needs:
                if dep not in self._steps:
                    raise GraphError(
                        f"Step {step.id!r} depends on unknown step {dep!r}"
                    )
        sorter = self._build_sorter()
        try:
            # Exhausting static_order() validates acyclicity.
            list(sorter.static_order())
        except CycleError as exc:
            raise GraphError(f"Cycle detected in test graph: {exc}") from exc

    def _build_sorter(self) -> TopologicalSorter[str]:
        graph = {sid: step.needs for sid, step in self._steps.items()}
        return TopologicalSorter(graph)

    def run(
        self,
        params: Mapping[str, Any] | None = None,
        *,
        max_workers: int = 1,
        trace_path: Path | None = None,
    ) -> RunReport:
        """Execute the DAG. Set max_workers > 1 to run independent steps in parallel."""
        if max_workers < 1:
            raise ValueError("max_workers must be >= 1")

        sorter = self._build_sorter()
        sorter.prepare()

        results: dict[str, StepResult] = {}
        blocked_steps: set[str] = set()
        order: list[str] = []

        trace_file = trace_path.open("w", encoding="utf-8") if trace_path else None
        try:
            while sorter.is_active():
                ready = sorter.get_ready()
                if max_workers == 1 or len(ready) == 1:
                    for sid in ready:
                        res, is_blocked = self._execute_step(
                            self._steps[sid], RunContext(params, results), blocked_steps
                        )
                        results[sid] = res
                        if is_blocked:
                            blocked_steps.add(sid)
                        order.append(sid)
                        self._write_trace(trace_file, sid, res)
                        sorter.done(sid)
                else:
                    snapshot = RunContext(params, results).snapshot()
                    blocked_snapshot = frozenset(blocked_steps)
                    with ThreadPoolExecutor(max_workers=min(max_workers, len(ready))) as pool:
                        futures = {
                            pool.submit(
                                self._execute_step, self._steps[sid], snapshot, blocked_snapshot
                            ): sid
                            for sid in ready
                        }
                        for fut in as_completed(futures):
                            sid = futures[fut]
                            res, is_blocked = fut.result()
                            results[sid] = res
                            if is_blocked:
                                blocked_steps.add(sid)
                            order.append(sid)
                            self._write_trace(trace_file, sid, res)
                            sorter.done(sid)
        finally:
            if trace_file is not None:
                trace_file.close()

        return RunReport(results=results, execution_order=tuple(order))

    def _execute_step(
        self,
        step: Step,
        ctx: RunContext,
        blocked_steps: set[str] | frozenset[str],
    ) -> tuple[StepResult, bool]:
        # 1. Upstream blocking/skip propagation (transitive for failures, direct for gate skips)
        if not step.always_run:
            blocked = [d for d in step.needs if d in blocked_steps]
            if blocked:
                return (
                    StepResult(
                        outcome=Outcome.SKIPPED,
                        summary=f"Skipped due to failed upstream: {', '.join(blocked)}",
                        attempts=0,
                    ),
                    True,
                )
            if step.skip_on_upstream_skip:
                skipped = [d for d in step.needs if ctx.outcome(d) == Outcome.SKIPPED]
                if skipped:
                    return (
                        StepResult(
                            outcome=Outcome.SKIPPED,
                            summary=f"Skipped due to skipped upstream: {', '.join(skipped)}",
                            attempts=0,
                        ),
                        False,
                    )

        # 2. Conditional gate predicate
        if step.when is not None:
            try:
                should_run = bool(step.when(ctx))
            except Exception as exc:  # noqa: BLE001 - convert arbitrary gate errors to ERROR outcome
                return (
                    StepResult(
                        outcome=Outcome.ERROR,
                        summary=f"Gate predicate raised {type(exc).__name__}: {exc}",
                        attempts=0,
                    ),
                    True,
                )
            if not should_run:
                return (
                    StepResult(
                        outcome=Outcome.SKIPPED,
                        summary="Gate predicate returned False",
                        attempts=0,
                    ),
                    False,
                )

        # 3. Execute with bounded retries on blocking outcomes
        start = time.perf_counter()
        last_result: StepResult | None = None
        for attempt in range(1, step.max_attempts + 1):
            try:
                res = step.run(ctx)
            except Exception as exc:  # noqa: BLE001 - convert arbitrary step errors to ERROR outcome
                res = StepResult(
                    outcome=Outcome.ERROR,
                    summary=f"{type(exc).__name__}: {exc}",
                )
            elapsed_ms = (time.perf_counter() - start) * 1000.0
            last_result = StepResult(
                outcome=res.outcome,
                summary=res.summary,
                data=res.data,
                attempts=attempt,
                duration_ms=elapsed_ms,
            )
            if not last_result.outcome.is_blocking:
                return last_result, False
        assert last_result is not None
        return last_result, True

    @staticmethod
    def _write_trace(fh: Any, step_id: str, res: StepResult) -> None:
        if fh is None:
            return
        record = {"step_id": step_id, **res.to_dict()}
        fh.write(json.dumps(record) + "\n")
        fh.flush()


def loop_step(
    *,
    id: str,
    body: Iterable[Step],
    max_iterations: int,
    needs: tuple[str, ...] = (),
    when: Callable[[RunContext], bool] | None = None,
    until: Callable[[RunReport], bool] | None = None,
    max_workers: int = 1,
    always_run: bool = False,
    skip_on_upstream_skip: bool = False,
) -> Step:
    """Create a bounded multi-step loop node backed by an inner GraphRunner.

    Runs `body` up to `max_iterations` times while keeping the outer graph strictly
    acyclic. Each iteration receives `iteration` (1-based) and `prev_report` in
    `ctx.params`, along with the outer run's params. Stops early when `until(report)`
    returns True (default: `not report.overall_outcome.is_blocking`).
    """
    if max_iterations < 1:
        raise GraphError(f"Loop step {id!r}: max_iterations must be >= 1")
    inner_runner = GraphRunner(body)
    stop_fn = until or (lambda report: not report.overall_outcome.is_blocking)

    def _run_loop(ctx: RunContext) -> StepResult:
        history: list[dict[str, Any]] = []
        last_report: RunReport | None = None
        converged = False
        for iteration in range(1, max_iterations + 1):
            iter_params = {
                **ctx.params,
                "iteration": iteration,
                "max_iterations": max_iterations,
                "prev_report": last_report,
            }
            report = inner_runner.run(params=iter_params, max_workers=max_workers)
            last_report = report
            history.append({"iteration": iteration, **report.to_dict()})
            if stop_fn(report):
                converged = True
                break

        assert last_report is not None
        if converged:
            outcome = (
                Outcome.INFO
                if (len(history) > 1 or last_report.overall_outcome == Outcome.INFO)
                else Outcome.PASS
            )
            summary = f"Converged in {len(history)}/{max_iterations} iteration(s)"
        else:
            outcome = (
                Outcome.ERROR
                if last_report.overall_outcome == Outcome.ERROR
                else Outcome.FAIL
            )
            summary = f"Did not converge after {max_iterations} iteration(s)"
        return StepResult(
            outcome=outcome,
            summary=summary,
            data={"iterations": history, "converged": converged, "count": len(history)},
        )

    return Step(
        id=id,
        run=_run_loop,
        needs=needs,
        when=when,
        always_run=always_run,
        skip_on_upstream_skip=skip_on_upstream_skip,
    )
