from __future__ import annotations

import json
import threading
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from graphlib import CycleError, TopologicalSorter
from pathlib import Path
from types import MappingProxyType
from typing import Any, Self

from .models import Outcome, RunContext, RunObserver, RunReport, Step, StepResult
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
    ) -> RunReport:
        """Execute the DAG.

        Set `max_workers > 1` to run independent steps in parallel.
        Set `artifact_dir` to persist each step's `data` as `<artifact_dir>/<step_id>.json`
        for downstream steps or external tools to consume.
        """
        if max_workers < 1:
            raise ValueError("max_workers must be >= 1")
        if artifact_dir is not None:
            artifact_dir.mkdir(parents=True, exist_ok=True)

        sorter = self._build_sorter()
        sorter.prepare()

        results: dict[str, StepResult] = {}
        blocked_steps: set[str] = set()
        order: list[str] = []

        trace_obs = JsonlTraceObserver(trace_path) if trace_path else None
        active_observers: list[RunObserver] = list(observers)
        if trace_obs is not None:
            trace_obs.__enter__()
            active_observers.append(trace_obs)

        try:
            while sorter.is_active():
                ready = sorter.get_ready()
                if max_workers == 1 or len(ready) == 1:
                    for sid in ready:
                        step = self._steps[sid]
                        self._notify_start(active_observers, step)
                        res, is_blocked = self._execute_step(
                            step,
                            RunContext(params, results, artifact_dir=artifact_dir),
                            blocked_steps,
                            artifact_dir,
                        )
                        results[sid] = res
                        if is_blocked:
                            blocked_steps.add(sid)
                        order.append(sid)
                        self._notify_end(active_observers, step, res)
                        sorter.done(sid)
                else:
                    snapshot = RunContext(params, results, artifact_dir=artifact_dir).snapshot()
                    blocked_snapshot = frozenset(blocked_steps)
                    with ThreadPoolExecutor(max_workers=min(max_workers, len(ready))) as pool:
                        futures = {}
                        for sid in ready:
                            step = self._steps[sid]
                            self._notify_start(active_observers, step)
                            futures[
                                pool.submit(
                                    self._execute_step,
                                    step,
                                    snapshot,
                                    blocked_snapshot,
                                    artifact_dir,
                                )
                            ] = sid
                        for fut in as_completed(futures):
                            sid = futures[fut]
                            step = self._steps[sid]
                            res, is_blocked = fut.result()
                            results[sid] = res
                            if is_blocked:
                                blocked_steps.add(sid)
                            order.append(sid)
                            self._notify_end(active_observers, step, res)
                            sorter.done(sid)
        finally:
            if trace_obs is not None:
                trace_obs.__exit__(None, None, None)

        return RunReport(results=results, execution_order=tuple(order))

    def _execute_step(
        self,
        step: Step,
        ctx: RunContext,
        blocked_steps: set[str] | frozenset[str],
        artifact_dir: Path | None,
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

        # 3. Execute with bounded retries on blocking outcomes + runtime contract check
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
            if res.outcome in (Outcome.PASS, Outcome.INFO) and step.produces:
                missing = [k for k in step.produces if k not in res.data]
                if missing:
                    res = StepResult(
                        outcome=Outcome.ERROR,
                        summary=f"Contract violation: missing required output key(s): {', '.join(missing)}",
                        data=res.data,
                    )
            if artifact_dir is not None and res.outcome != Outcome.SKIPPED:
                try:
                    payload = res.to_json(indent=2) + "\n"
                except (TypeError, ValueError) as exc:
                    res = StepResult(
                        outcome=Outcome.ERROR,
                        summary=f"JSON artifact serialization failed: {exc}",
                    )
                else:
                    (artifact_dir / f"{step.id}.json").write_text(payload, encoding="utf-8")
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
        produces=("iterations", "converged", "count"),
    )
