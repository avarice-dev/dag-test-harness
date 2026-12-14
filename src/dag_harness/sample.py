"""General sample pipeline: testing a software package against a target device.

Demonstrates:
- Probing device state to decide whether an OS upgrade, downgrade, or no-op is needed
- Conditional branching (`when` gates)
- Bounded retries (`max_attempts`) for flaky hardware/boot steps
- Parallel independent checks (`check_functional` + `check_telemetry`)
- `PASS` / `INFO` / `FAIL` outcomes (`INFO` does not block downstream checks, but
  triggers diagnostics and surfaces in the final report)
- `always_run=True` teardown/restore that runs even after upstream failures
"""

from __future__ import annotations

from .models import Outcome, RunContext, Step, StepResult
from .runner import GraphRunner


def _parse_version(v: str) -> tuple[int, ...]:
    return tuple(int(part) for part in v.split("."))


def probe_device(ctx: RunContext) -> StepResult:
    current_os = str(ctx.params.get("current_os", "2.0"))
    target_os = str(ctx.params.get("target_os", "2.0"))
    cur, tgt = _parse_version(current_os), _parse_version(target_os)

    if cur < tgt:
        action = "upgrade"
    elif cur > tgt:
        action = "downgrade"
    else:
        action = "none"

    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Device online (os={current_os}, target={target_os}, action={action})",
        data={"current_os": current_os, "target_os": target_os, "os_action": action},
    )


def upgrade_os(ctx: RunContext) -> StepResult:
    target_os = ctx.data("probe_device", "target_os")
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Upgraded device OS to {target_os}",
        data={"active_os": target_os},
    )


def downgrade_os(ctx: RunContext) -> StepResult:
    target_os = ctx.data("probe_device", "target_os")
    # Example of INFO: downgrade succeeded, but required a fallback reset path.
    if ctx.params.get("downgrade_fallback"):
        return StepResult(
            outcome=Outcome.INFO,
            summary=f"Downgraded device OS to {target_os} via fallback recovery path",
            data={"active_os": target_os, "used_fallback": True},
        )
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Downgraded device OS to {target_os}",
        data={"active_os": target_os, "used_fallback": False},
    )


def verify_os_ready(ctx: RunContext) -> StepResult:
    target_os = ctx.data("probe_device", "target_os")
    if ctx.outcome("upgrade_os") == Outcome.PASS:
        active_os = ctx.data("upgrade_os", "active_os")
    elif ctx.outcome("downgrade_os") in (Outcome.PASS, Outcome.INFO):
        active_os = ctx.data("downgrade_os", "active_os")
    else:
        active_os = ctx.data("probe_device", "current_os")

    if active_os != target_os:
        return StepResult(
            outcome=Outcome.FAIL,
            summary=f"Expected OS {target_os}, observed {active_os}",
        )
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Device booted and ready on OS {active_os}",
        data={"active_os": active_os},
    )


def deploy_software(ctx: RunContext) -> StepResult:
    build = str(ctx.params.get("software_version", "1.4.0"))
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Deployed software {build} to device",
        data={"software_version": build},
    )


def check_functional(ctx: RunContext) -> StepResult:
    if ctx.params.get("simulate_fail"):
        return StepResult(
            outcome=Outcome.FAIL,
            summary="Functional check failed: unexpected response from device under test",
            data={"failed_checks": 1},
        )
    return StepResult(
        outcome=Outcome.PASS,
        summary="All functional checks passed",
        data={"failed_checks": 0},
    )


def check_telemetry(ctx: RunContext) -> StepResult:
    if ctx.params.get("simulate_info"):
        return StepResult(
            outcome=Outcome.INFO,
            summary="Telemetry within hard limits, but latency exceeded advisory threshold",
            data={"advisory_warnings": 1},
        )
    return StepResult(
        outcome=Outcome.PASS,
        summary="Telemetry within nominal bounds",
        data={"advisory_warnings": 0},
    )


def collect_diagnostics(ctx: RunContext) -> StepResult:
    reasons = []
    if ctx.any_failed():
        reasons.append("failure")
    if ctx.any_info():
        reasons.append("info")
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Collected device diagnostics bundle ({', '.join(reasons)})",
        data={"bundle_collected": True},
    )


def teardown_device(ctx: RunContext) -> StepResult:
    return StepResult(
        outcome=Outcome.PASS,
        summary="Restored device to clean baseline state",
    )


def build_sample_runner() -> GraphRunner:
    """Build the sample hardware/software validation DAG."""
    steps = [
        Step(id="probe_device", run=probe_device),
        Step(
            id="upgrade_os",
            needs=("probe_device",),
            when=lambda ctx: ctx.data("probe_device", "os_action") == "upgrade",
            max_attempts=2,
            run=upgrade_os,
        ),
        Step(
            id="downgrade_os",
            needs=("probe_device",),
            when=lambda ctx: ctx.data("probe_device", "os_action") == "downgrade",
            max_attempts=2,
            run=downgrade_os,
        ),
        Step(
            id="verify_os_ready",
            needs=("upgrade_os", "downgrade_os"),
            max_attempts=2,
            run=verify_os_ready,
        ),
        Step(
            id="deploy_software",
            needs=("verify_os_ready",),
            run=deploy_software,
        ),
        Step(
            id="check_functional",
            needs=("deploy_software",),
            run=check_functional,
        ),
        Step(
            id="check_telemetry",
            needs=("deploy_software",),
            run=check_telemetry,
        ),
        Step(
            id="collect_diagnostics",
            needs=("check_functional", "check_telemetry"),
            always_run=True,
            when=lambda ctx: ctx.any_failed() or ctx.any_info(),
            run=collect_diagnostics,
        ),
        Step(
            id="teardown_device",
            needs=("collect_diagnostics",),
            always_run=True,
            run=teardown_device,
        ),
    ]
    return GraphRunner(steps)
