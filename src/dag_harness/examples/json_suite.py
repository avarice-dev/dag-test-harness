"""Custom-suite example combining JSON data contracts and execution diagnostics."""

from __future__ import annotations

import json
from collections.abc import Callable

from dag_harness import GraphRunner, Outcome, RunContext, Step, StepResult, loop_step


def demo_probe(target: str) -> str:
    """Stand in for a client or tool that returns JSON."""
    temperatures = {"east": 42, "west": 48}
    return json.dumps({"target": target, "metrics": {"temperature": temperatures[target]}})


def probe_steps(target: str, fetch_json: Callable[[str], str]) -> tuple[Step, Step]:
    probe_id = f"{target}_probe"

    def probe(_: RunContext) -> StepResult:
        return StepResult.from_json(Outcome.PASS, fetch_json(target), f"Read {target} metrics")

    def validate(ctx: RunContext) -> StepResult:
        payload = ctx.read_json(probe_id)
        temperature = payload["metrics"]["temperature"]
        limit = ctx.params.get("limit", 50)
        outcome = Outcome.PASS if temperature <= limit else Outcome.FAIL
        return StepResult(outcome, f"{target} temperature {temperature}, limit {limit}", {
            "temperature": temperature,
        })

    return (
        Step(probe_id, probe, produces=("target", "metrics")),
        Step(
            f"{target}_validate", validate, needs=(probe_id,),
            consumes=((probe_id, "metrics"),), produces=("temperature",),
        ),
    )


def verify_delivery(ctx: RunContext) -> StepResult:
    if ctx.params["iteration"] == 1:
        return StepResult(Outcome.FAIL, "Simulated delivery is still pending")
    return StepResult(Outcome.PASS, "Delivery confirmed")


def summarize(ctx: RunContext) -> StepResult:
    temperatures = {
        target: ctx.read_json(f"{target}_validate")["temperature"]
        for target in ("east", "west")
        if ctx.outcome(f"{target}_validate") in (Outcome.PASS, Outcome.INFO)
    }
    return StepResult(Outcome.PASS, "Collected available readings", {"temperatures": temperatures})


def build_runner() -> GraphRunner:
    """Factory for `dag-harness --factory dag_harness.examples.json_suite:build_runner`."""
    return GraphRunner([
        *probe_steps("east", demo_probe),
        *probe_steps("west", demo_probe),
        loop_step(
            id="delivery",
            body=[Step("verify", verify_delivery)],
            needs=("east_validate", "west_validate"),
            when=lambda ctx: ctx.params.get("publish", True),
            max_iterations=2,
        ),
        Step(
            "summary", summarize, needs=("east_validate", "west_validate", "delivery"),
            always_run=True,
        ),
    ])
