from __future__ import annotations

import json
import threading
import time
from collections import deque
from collections.abc import Callable, Iterable, Mapping, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, as_completed, wait
from contextlib import ExitStack
from dataclasses import replace
from graphlib import CycleError, TopologicalSorter
from pathlib import Path
from tempfile import mkdtemp
from types import MappingProxyType
from typing import Any, Self

from ._artifacts import artifact_names, publish_artifact
from .models import (
    ContextScope,
    Outcome,
    RunContext,
    RunEvent,
    RunObserver,
    RunReport,
    SkipReason,
    Step,
    StepResult,
    _AncestorResults,
    _CompletedStep,
    _RunFrame,
)
from .render import render_graph


class GraphError(ValueError):
    """Raised when the step graph or its data contracts are invalid."""


class JsonlTraceObserver:
    """Built-in RunObserver that appends one JSON line per completed step."""

    def __init__(self, path: Path) -> None:
        self._path = path
        self._lock = threading.Lock()
        self._fh: Any = None

    def __enter__(self) -> Self:
        self._fh = self._path.open("w", encoding="utf-8")
        return self

    def __exit__(self, *_: object) -> None:
        if self._fh is not None:
            self._fh.close()
            self._fh = None

    def on_step_start(self, step: Step) -> None:
        return None

    def on_step_end(self, step: Step, result: StepResult) -> None:
        if self._fh is None:
            return
        record = {"step_id": step.id, **result.to_dict()}
        with self._lock:
            self._fh.write(json.dumps(record) + "\n")
            self._fh.flush()


class _RunEvents:
    def __init__(
        self, callback: Callable[[RunEvent], None] | None, include_attempts: bool
    ) -> None:
        self.callback = callback
        self.history: list[RunEvent] | None = [] if include_attempts else None
        self.error: Exception | None = None
        self.lock = threading.Lock()

    def emit(self, event: RunEvent) -> None:
        with self.lock:
            if self.history is not None and event.kind == "attempt_finished":
                self.history.append(event)
            callback = self.callback
        if callback is not None:
            try:
                callback(event)
            except Exception as exc:
                with self.lock:
                    if self.error is None:
                        self.error = exc
                        self.callback = None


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

    @property
    def steps(self) -> Mapping[str, Step]:
        """Read-only view of registered steps keyed by step id."""
        return MappingProxyType(self._steps)

    def ancestors(self, step_id: str) -> frozenset[str]:
        """Return all transitive upstream dependency IDs for `step_id`."""
        if step_id not in self._steps:
            raise GraphError(f"Unknown step id: {step_id!r}")
        seen: set[str] = set()
        stack = list(self._steps[step_id].needs)
        while stack:
            cur = stack.pop()
            if cur not in seen:
                seen.add(cur)
                stack.extend(self._steps[cur].needs)
        return frozenset(seen)

    def render_graph(self, report: RunReport | None = None) -> str:
        """Render the DAG topology (and optional RunReport outcomes) for the terminal."""
        return render_graph(self, report=report)

    def to_dict(self) -> dict[str, Any]:
        """Serialize the static graph topology and declared data contracts."""
        return {
            "steps": [
                {
                    "id": s.id,
                    "needs": list(s.needs),
                    "always_run": s.always_run,
                    "skip_on_upstream_skip": s.skip_on_upstream_skip,
                    "max_attempts": s.max_attempts,
                    "produces": list(s.produces),
                    "consumes": [list(pair) for pair in s.consumes],
                }
                for s in self._steps.values()
            ]
        }

    def validate(self) -> None:
        """Fail fast on unknown deps, cycles, or broken produces/consumes contracts."""
        for step in self._steps.values():
            for dep in step.needs:
                if dep not in self._steps:
                    raise GraphError(
                        f"Step {step.id!r} depends on unknown step {dep!r}"
                    )
        sorter = self._build_sorter()
        try:
            list(sorter.static_order())
        except CycleError as exc:
            raise GraphError(f"Cycle detected in test graph: {exc}") from exc

        # Validate static data contracts (`consumes` must reference a strict ancestor
        # and, if that ancestor declares `produces`, the key must be declared there).
        for step in self._steps.values():
            if not step.consumes:
                continue
            anc = self.ancestors(step.id)
            for src_id, key in step.consumes:
                if src_id not in self._steps:
                    raise GraphError(
                        f"Step {step.id!r} consumes ({src_id!r}, {key!r}) from unknown step"
                    )
                if src_id not in anc:
                    raise GraphError(
                        f"Step {step.id!r} consumes ({src_id!r}, {key!r}), "
                        f"but {src_id!r} is not an upstream ancestor"
                    )
                src = self._steps[src_id]
                if src.produces and key not in src.produces:
                    raise GraphError(
                        f"Step {step.id!r} consumes key {key!r} from {src_id!r}, "
                        f"which only declares produces={list(src.produces)}"
                    )

    def _build_sorter(self) -> TopologicalSorter[str]:
        graph = {sid: step.needs for sid, step in self._steps.items()}
        return TopologicalSorter(graph)

    def run(
        self,
        params: Mapping[str, Any] | None = None,
        *,
        max_workers: int = 1,
        trace_path: Path | None = None,
        artifact_dir: Path | None = None,
        observers: Sequence[RunObserver] = (),
        on_event: Callable[[RunEvent], None] | None = None,
        include_attempts: bool = False,
        context_scope: ContextScope = "completed",
    ) -> RunReport:
        """Execute the DAG, optionally recording events and run-scoped artifacts.

        With multiple workers, ancestor scope releases dependents as their own
        prerequisites finish. Completed scope preserves the original batch behavior.
        """
        if max_workers < 1:
            raise ValueError("max_workers must be >= 1")
        if context_scope not in ("completed", "ancestors"):
            raise ValueError("context_scope must be 'completed' or 'ancestors'")
        if artifact_dir is not None:
            artifact_dir.mkdir(parents=True, exist_ok=True)
            artifact_dir = Path(mkdtemp(prefix="run-", dir=artifact_dir))

        events = _RunEvents(on_event, include_attempts) if on_event is not None or include_attempts else None
        frame = _RunFrame(scope=context_scope, emit=events.emit if events is not None else None)
        with ExitStack() as stack:
            active_observers = list(observers)
            if trace_path is not None:
                active_observers.append(stack.enter_context(JsonlTraceObserver(trace_path)))
            report = self._run(
                params, max_workers, frame, artifact_dir=artifact_dir, observers=active_observers
            )
        if events is not None:
            if events.error is not None:
                raise events.error
            if events.history is not None:
                report = replace(report, attempt_history=tuple(events.history))
        return report

    def _run(
        self,
        params: Mapping[str, Any] | None,
        max_workers: int,
        frame: _RunFrame,
        *,
        artifact_dir: Path | None = None,
        observers: Sequence[RunObserver] = (),
    ) -> RunReport:
        if max_workers < 1:
            raise ValueError("max_workers must be >= 1")
        sorter = self._build_sorter()
        sorter.prepare()
        results: dict[str, StepResult] = {}
        completed: dict[str, _CompletedStep] = {}
        blocked_steps: set[str] = set()
        order: list[str] = []
        filenames = artifact_names(self._steps) if artifact_dir is not None else None

        def context(step_id: str | None = None) -> RunContext:
            visible: Mapping[str, StepResult] = results
            if frame.scope == "ancestors":
                assert step_id is not None
                visible = _AncestorResults({
                    dep: completed[dep] for dep in self._steps[step_id].needs
                })
            return RunContext(
                params, visible, artifact_dir, _artifact_names=filenames, _frame=frame
            )

        def finish(step: Step, execution: tuple[StepResult, bool]) -> None:
            result, is_blocked = execution
            results[step.id] = result
            if frame.scope == "ancestors":
                completed[step.id] = _CompletedStep(
                    result, {dep: completed[dep] for dep in step.needs}
                )
            if is_blocked:
                blocked_steps.add(step.id)
            order.append(step.id)
            self._notify_end(observers, step, result)
            sorter.done(step.id)

        if frame.scope == "ancestors" and max_workers > 1:
            ready = deque(sorter.get_ready())
            pending: dict[Future[tuple[StepResult, bool]], Step] = {}
            with ThreadPoolExecutor(max_workers=max_workers) as pool:
                while ready or pending:
                    while ready and len(pending) < max_workers:
                        step = self._steps[ready.popleft()]
                        self._notify_start(observers, step)
                        blocked = frozenset(dep for dep in step.needs if dep in blocked_steps)
                        future = pool.submit(self._execute_step, step, context(step.id), blocked)
                        pending[future] = step
                    done, _ = wait(pending, return_when=FIRST_COMPLETED)
                    for future in done:
                        finish(pending.pop(future), future.result())
                    ready.extend(sorter.get_ready())
        else:
            while sorter.is_active():
                batch = sorter.get_ready()
                if max_workers == 1 or len(batch) == 1:
                    for sid in batch:
                        step = self._steps[sid]
                        self._notify_start(observers, step)
                        finish(step, self._execute_step(step, context(sid), blocked_steps))
                else:
                    snapshot = context()
                    blocked_snapshot = frozenset(blocked_steps)
                    with ThreadPoolExecutor(max_workers=min(max_workers, len(batch))) as pool:
                        futures = {}
                        for sid in batch:
                            step = self._steps[sid]
                            self._notify_start(observers, step)
                            future = pool.submit(self._execute_step, step, snapshot, blocked_snapshot)
                            futures[future] = step
                        for future in as_completed(futures):
                            finish(futures[future], future.result())

        return RunReport(results=results, execution_order=tuple(order), artifact_dir=artifact_dir)

    def _execute_step(
        self,
        step: Step,
        ctx: RunContext,
        blocked_steps: set[str] | frozenset[str],
    ) -> tuple[StepResult, bool]:
        result, is_blocked = self._step_result(step, ctx, blocked_steps)
        frame = ctx._frame
        if frame.emit is not None and frame.loop_path:
            frame.emit(RunEvent(
                "nested_step_finished", (*frame.loop_path, step.id), frame.loop_iterations,
                result.outcome, result.summary, result.duration_ms,
            ))
        return result, is_blocked

    def _step_result(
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
                        skip_reason=SkipReason("upstream_blocked", tuple(blocked)),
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
                            skip_reason=SkipReason("upstream_skipped", tuple(skipped)),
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
                        skip_reason=SkipReason("gate_false"),
                    ),
                    False,
                )

        path = ctx._artifact_path(step.id)
        frame = ctx._frame
        start = time.perf_counter()
        for attempt in range(1, step.max_attempts + 1):
            attempt_started = time.perf_counter() if frame.emit is not None else start
            try:
                result = step.run(ctx)
                if not isinstance(result, StepResult):
                    raise TypeError("Step callable must return a StepResult")
            except Exception as exc:  # noqa: BLE001
                result = StepResult(Outcome.ERROR, f"{type(exc).__name__}: {exc}")

            if result.outcome in (Outcome.PASS, Outcome.INFO) and step.produces:
                missing = [key for key in step.produces if key not in result.data]
                if missing:
                    result = StepResult(
                        Outcome.ERROR,
                        f"Contract violation: missing required output key(s): {', '.join(missing)}",
                        data=result.data,
                    )

            payload = None
            if path is not None and result.outcome != Outcome.SKIPPED:
                try:
                    payload = result.to_json(indent=2) + "\n"
                except (TypeError, ValueError, RecursionError) as exc:
                    result = StepResult(Outcome.ERROR, f"JSON artifact serialization failed: {exc}")

            if frame.emit is not None:
                frame.emit(RunEvent(
                    "attempt_finished", (*frame.loop_path, step.id), frame.loop_iterations,
                    result.outcome, result.summary, (time.perf_counter() - attempt_started) * 1000,
                    attempt,
                ))
            if not result.outcome.is_blocking or attempt == step.max_attempts:
                break

        if path is not None and payload is not None:
            try:
                publish_artifact(path, payload)
            except OSError as exc:
                result = StepResult(Outcome.ERROR, f"Could not publish artifact for {step.id!r}: {exc}")

        elapsed_ms = (time.perf_counter() - start) * 1000
        final = replace(result, attempts=attempt, duration_ms=elapsed_ms)
        return final, final.outcome.is_blocking

    @staticmethod
    def _notify_start(observers: Sequence[RunObserver], step: Step) -> None:
        for obs in observers:
            obs.on_step_start(step)

    @staticmethod
    def _notify_end(observers: Sequence[RunObserver], step: Step, result: StepResult) -> None:
        for obs in observers:
            obs.on_step_end(step, result)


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
            frame = ctx._frame
            inner_frame = replace(
                frame,
                loop_path=(*frame.loop_path, id),
                loop_iterations=(*frame.loop_iterations, iteration),
            )
            report = inner_runner._run(iter_params, max_workers, inner_frame)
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
        produces=("iterations", "converged", "count"),
    )
