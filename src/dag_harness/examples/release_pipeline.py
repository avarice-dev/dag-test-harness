"""Example 2: Wide fan-out matrix + approval gate + skip-propagation cascade.

Topology:
  prepare -> {lint, unit_tests, integration_tests, security_scan}
          -> approval_gate (when approved)
          -> deploy_canary (skip_on_upstream_skip)
          -> canary_soak (skip_on_upstream_skip, max_attempts=2)
          -> promote_prod (skip_on_upstream_skip)
          -> notify (always_run)
"""

from __future__ import annotations

from typing import Any

from ..models import Outcome, RunContext, Step, StepResult
from ..runner import GraphRunner

RELEASE_SCENARIOS: dict[str, dict[str, Any]] = {
    "promote": {"ref": "v2.4.0", "approved": True},
    "advisory": {"ref": "v2.4.1", "approved": True, "low_sev_advisory": True},
    "dry_run": {"ref": "pr-412", "approved": False},
    "fail": {"ref": "v2.4.2", "approved": True, "integration_fail": True},
}


def prepare(ctx: RunContext) -> StepResult:
    ref = str(ctx.params.get("ref", "main"))
    return StepResult(outcome=Outcome.PASS, summary=f"Checked out {ref}", data={"ref": ref})


def lint(_: RunContext) -> StepResult:
    return StepResult(outcome=Outcome.PASS, summary="Lint and static analysis clean")


def unit_tests(_: RunContext) -> StepResult:
    return StepResult(outcome=Outcome.PASS, summary="Unit tests passed", data={"passed": 142})


def integration_tests(ctx: RunContext) -> StepResult:
    if ctx.params.get("integration_fail"):
        return StepResult(
            outcome=Outcome.FAIL,
            summary="Integration test failed: checkout endpoint returned 500",
        )
    return StepResult(outcome=Outcome.PASS, summary="Integration tests passed", data={"passed": 28})


def security_scan(ctx: RunContext) -> StepResult:
    if ctx.params.get("low_sev_advisory"):
        return StepResult(
            outcome=Outcome.INFO,
            summary="No critical issues; 1 low-severity dependency advisory noted",
            data={"advisories": 1},
        )
    return StepResult(outcome=Outcome.PASS, summary="Security scan clean", data={"advisories": 0})


def approval_gate(ctx: RunContext) -> StepResult:
    ref = ctx.data("prepare", "ref")
    return StepResult(outcome=Outcome.PASS, summary=f"Release gate approved for {ref}")


def deploy_canary(ctx: RunContext) -> StepResult:
    ref = ctx.data("prepare", "ref")
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Deployed {ref} to 5% canary fleet",
        data={"canary_ref": ref},
    )


def canary_soak(ctx: RunContext) -> StepResult:
    ref = ctx.data("deploy_canary", "canary_ref")
    return StepResult(outcome=Outcome.PASS, summary=f"Canary soak healthy for {ref}")


def promote_prod(ctx: RunContext) -> StepResult:
    ref = ctx.data("deploy_canary", "canary_ref")
    return StepResult(outcome=Outcome.PASS, summary=f"Promoted {ref} to 100% production")


def notify(ctx: RunContext) -> StepResult:
    status = "FAILED" if ctx.any_failed() else ("INFO" if ctx.any_info() else "PASSED")
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Sent release notification (status={status})",
        data={"reported_status": status},
    )


def build_release_runner() -> GraphRunner:
    return GraphRunner([
        Step(id="prepare", run=prepare),
        Step(id="lint", needs=("prepare",), run=lint),
        Step(id="unit_tests", needs=("prepare",), run=unit_tests),
        Step(id="integration_tests", needs=("prepare",), run=integration_tests),
        Step(id="security_scan", needs=("prepare",), run=security_scan),
        Step(
            id="approval_gate",
            needs=("lint", "unit_tests", "integration_tests", "security_scan"),
            when=lambda ctx: bool(ctx.params.get("approved", True)),
            run=approval_gate,
        ),
        Step(
            id="deploy_canary",
            needs=("approval_gate",),
            skip_on_upstream_skip=True,
            run=deploy_canary,
        ),
        Step(
            id="canary_soak",
            needs=("deploy_canary",),
            skip_on_upstream_skip=True,
            max_attempts=2,
            run=canary_soak,
        ),
        Step(
            id="promote_prod",
            needs=("canary_soak",),
            skip_on_upstream_skip=True,
            run=promote_prod,
        ),
        Step(
            id="notify",
            needs=("promote_prod",),
            always_run=True,
            run=notify,
        ),
    ])
