from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from enum import Enum
from types import MappingProxyType
from typing import Any


class Outcome(str, Enum):
    """Outcome of a single step (or overall pipeline run).

    - PASS: Clear pass.
    - INFO: Not a hard failure, but not a clean pass (e.g. non-fatal anomaly,
            fallback path taken, or advisory warning). Does not block downstream
            steps by default, and surfaces in the final report.
    - FAIL: Hard test/assertion failure. Blocks normal downstream steps.
    - SKIPPED: Step did not run (gate predicate returned False or upstream failed).
    - ERROR: Unhandled exception during step execution. Blocks normal downstream steps.
    """

    PASS = "pass"
    INFO = "info"
    FAIL = "fail"
    SKIPPED = "skipped"
    ERROR = "error"

    @property
    def is_blocking(self) -> bool:
        return self in (Outcome.FAIL, Outcome.ERROR)


@dataclass(frozen=True)
class StepResult:
    outcome: Outcome
    summary: str = ""
    data: Mapping[str, Any] = field(default_factory=dict)
    attempts: int = 1
    duration_ms: float = 0.0

    def __post_init__(self) -> None:
        # Freeze shallow dict view so downstream steps cannot mutate upstream outputs.
        object.__setattr__(self, "data", MappingProxyType(dict(self.data)))

    def to_dict(self) -> dict[str, Any]:
        return {
            "outcome": self.outcome.value,
            "summary": self.summary,
            "data": dict(self.data),
            "attempts": self.attempts,
            "duration_ms": round(self.duration_ms, 2),
        }


class RunContext:
    """Read-only view of run parameters and completed upstream step results."""

    def __init__(
        self,
        params: Mapping[str, Any] | None = None,
        results: Mapping[str, StepResult] | None = None,
    ) -> None:
        self._params = MappingProxyType(dict(params or {}))
        self._results: dict[str, StepResult] = dict(results or {})

    @property
    def params(self) -> Mapping[str, Any]:
        return self._params

    def result(self, step_id: str) -> StepResult:
        return self._results[step_id]

    def has_result(self, step_id: str) -> bool:
        return step_id in self._results

    def outcome(self, step_id: str) -> Outcome:
        return self._results[step_id].outcome

    def data(self, step_id: str, key: str, default: Any = None) -> Any:
        return self._results[step_id].data.get(key, default)

    def any_failed(self) -> bool:
        return any(r.outcome.is_blocking for r in self._results.values())

    def any_info(self) -> bool:
        return any(r.outcome == Outcome.INFO for r in self._results.values())

    def snapshot(self) -> RunContext:
        """Return an isolated read-only snapshot for safe concurrent step reads."""
        return RunContext(params=self._params, results=self._results)


@dataclass(frozen=True)
class Step:
    """A single node in the test DAG."""

    id: str
    run: Callable[[RunContext], StepResult]
    needs: tuple[str, ...] = ()
    when: Callable[[RunContext], bool] | None = None
    max_attempts: int = 1
    # If True, run even when an upstream dependency failed/errored (e.g. teardown/diagnostics).
    always_run: bool = False
    # If True, skip this step when any direct dependency was SKIPPED (unless always_run=True).
    skip_on_upstream_skip: bool = False


@dataclass(frozen=True)
class RunReport:
    results: Mapping[str, StepResult]
    execution_order: tuple[str, ...]

    @property
    def overall_outcome(self) -> Outcome:
        outcomes = [r.outcome for r in self.results.values()]
        if any(o == Outcome.ERROR for o in outcomes):
            return Outcome.ERROR
        if any(o == Outcome.FAIL for o in outcomes):
            return Outcome.FAIL
        if any(o == Outcome.INFO for o in outcomes):
            return Outcome.INFO
        if all(o == Outcome.SKIPPED for o in outcomes):
            return Outcome.SKIPPED
        return Outcome.PASS

    def to_dict(self) -> dict[str, Any]:
        return {
            "overall_outcome": self.overall_outcome.value,
            "execution_order": list(self.execution_order),
            "steps": {sid: self.results[sid].to_dict() for sid in self.execution_order},
        }
