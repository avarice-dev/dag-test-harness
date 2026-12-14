"""Example 4: Bounded multi-step convergence loop (`loop_step`).

Topology:
  seed_environment
   └──> converge_loop (max_iterations=3, inner DAG):
          apply_state -> run_verification -> remediate (always_run, when any_failed)
         └──> certify_result
                └──> archive_report (always_run)

Demonstrates a multi-step retry/remediation loop while keeping the outer DAG
strictly acyclic. Converging on iteration 1 yields PASS; converging after
remediation yields INFO; exhausting max_iterations yields FAIL.
"""

from __future__ import annotations

from typing import Any

from ..models import Outcome, RunContext, Step, StepResult
from ..runner import GraphRunner, loop_step

CONVERGENCE_SCENARIOS: dict[str, dict[str, Any]] = {
    "first_try": {"converge_on_iteration": 1},
    "healed": {"converge_on_iteration": 2},
    "exhausted": {"converge_on_iteration": 99},
}


def seed_environment(_: RunContext) -> StepResult:
    return StepResult(outcome=Outcome.PASS, summary="Seeded clean test environment")


def apply_state(ctx: RunContext) -> StepResult:
    it = ctx.params["iteration"]
    return StepResult(outcome=Outcome.PASS, summary=f"Applied candidate state (attempt {it})")


def run_verification(ctx: RunContext) -> StepResult:
    it = int(ctx.params["iteration"])
    target = int(ctx.params.get("converge_on_iteration", 1))
    if it < target:
        return StepResult(
            outcome=Outcome.FAIL,
            summary=f"Verification failed on attempt {it} (not yet converged)",
        )
    return StepResult(outcome=Outcome.PASS, summary=f"Verification passed on attempt {it}")


def remediate(ctx: RunContext) -> StepResult:
    it = ctx.params["iteration"]
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Applied auto-remediation after attempt {it} failure",
    )


def certify_result(ctx: RunContext) -> StepResult:
    count = ctx.data("converge_loop", "count")
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Certified converged state after {count} iteration(s)",
    )


def archive_report(ctx: RunContext) -> StepResult:
    converged = ctx.data("converge_loop", "converged", False)
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Archived convergence report (converged={converged})",
    )


def build_convergence_runner() -> GraphRunner:
    inner_body = [
        Step(id="apply_state", run=apply_state),
        Step(id="run_verification", needs=("apply_state",), run=run_verification),
        Step(
            id="remediate",
            needs=("run_verification",),
            always_run=True,
            when=lambda ctx: ctx.any_failed(),
            run=remediate,
        ),
    ]
    return GraphRunner([
        Step(id="seed_environment", run=seed_environment),
        loop_step(
            id="converge_loop",
            needs=("seed_environment",),
            body=inner_body,
            max_iterations=3,
        ),
        Step(id="certify_result", needs=("converge_loop",), run=certify_result),
        Step(
            id="archive_report",
            needs=("certify_result",),
            always_run=True,
            run=archive_report,
        ),
    ])
