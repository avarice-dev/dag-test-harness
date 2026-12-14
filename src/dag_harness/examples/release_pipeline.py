"""Example 2: Software release / CI-CD validation pipeline.

Demonstrates parallel test + security stages, non-blocking INFO security
advisories, conditional staging deployment, bounded smoke-test retries,
and an always-run summary/notification step.
"""

from __future__ import annotations

from typing import Any

from ..models import Outcome, RunContext, Step, StepResult
from ..runner import GraphRunner

RELEASE_SCENARIOS: dict[str, dict[str, Any]] = {
    "clean": {"ref": "v2.4.0", "deploy_staging": True},
    "advisory": {"ref": "v2.4.1", "deploy_staging": True, "low_sev_advisory": True},
    "dry_run": {"ref": "pr-412", "deploy_staging": False},
    "fail": {"ref": "v2.4.2", "deploy_staging": True, "integration_fail": True},
}


def lint_and_typecheck(ctx: RunContext) -> StepResult:
    ref = str(ctx.params.get("ref", "main"))
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Lint and typecheck clean for {ref}",
        data={"ref": ref},
    )


def unit_tests(_: RunContext) -> StepResult:
    return StepResult(
        outcome=Outcome.PASS,
        summary="Unit tests passed",
        data={"tests_run": 142},
    )


def integration_tests(ctx: RunContext) -> StepResult:
    if ctx.params.get("integration_fail"):
        return StepResult(
            outcome=Outcome.FAIL,
            summary="Integration test failed: checkout endpoint returned 500",
        )
    return StepResult(
        outcome=Outcome.PASS,
        summary="Integration tests passed",
        data={"tests_run": 28},
    )


def security_scan(ctx: RunContext) -> StepResult:
    if ctx.params.get("low_sev_advisory"):
        return StepResult(
            outcome=Outcome.INFO,
            summary="No critical issues; 1 low-severity dependency advisory noted",
            data={"advisories": 1},
        )
    return StepResult(
        outcome=Outcome.PASS,
        summary="Security scan clean",
        data={"advisories": 0},
    )


def build_artifact(ctx: RunContext) -> StepResult:
    ref = ctx.data("lint_and_typecheck", "ref")
    artifact = f"app-{ref}.tar.gz"
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Built release artifact {artifact}",
        data={"artifact": artifact},
    )


def deploy_staging(ctx: RunContext) -> StepResult:
    artifact = ctx.data("build_artifact", "artifact")
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Deployed {artifact} to staging",
        data={"staging_url": "https://staging.example.invalid"},
    )


def smoke_test(ctx: RunContext) -> StepResult:
    url = ctx.data("deploy_staging", "staging_url")
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Smoke checks passed against {url}",
    )


def publish_summary(ctx: RunContext) -> StepResult:
    status = "FAILED" if ctx.any_failed() else ("INFO" if ctx.any_info() else "PASSED")
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Published release pipeline report (status={status})",
        data={"reported_status": status},
    )


def build_release_runner() -> GraphRunner:
    return GraphRunner([
        Step(id="lint_and_typecheck", run=lint_and_typecheck),
        Step(id="unit_tests", needs=("lint_and_typecheck",), run=unit_tests),
        Step(id="integration_tests", needs=("lint_and_typecheck",), run=integration_tests),
        Step(id="security_scan", needs=("lint_and_typecheck",), run=security_scan),
        Step(
            id="build_artifact",
            needs=("unit_tests", "integration_tests", "security_scan"),
            run=build_artifact,
        ),
        Step(
            id="deploy_staging",
            needs=("build_artifact",),
            when=lambda ctx: bool(ctx.params.get("deploy_staging", True)),
            run=deploy_staging,
        ),
        Step(
            id="smoke_test",
            needs=("deploy_staging",),
            skip_on_upstream_skip=True,
            max_attempts=2,
            run=smoke_test,
        ),
        Step(
            id="publish_summary",
            needs=("smoke_test",),
            always_run=True,
            run=publish_summary,
        ),
    ])
