"""Example 3: Data ingestion and quality validation pipeline.

Demonstrates conditional backfill, parallel freshness + distribution checks,
advisory drift surfaced as INFO vs. hard threshold breach as FAIL, and
always-run staging cleanup.
"""

from __future__ import annotations

from typing import Any

from ..models import Outcome, RunContext, Step, StepResult
from ..runner import GraphRunner

DATA_SCENARIOS: dict[str, dict[str, Any]] = {
    "clean": {"batch_id": "2026-12-13", "missing_rows": 0, "drift_score": 0.02},
    "drift": {"batch_id": "2026-12-13", "missing_rows": 15, "drift_score": 0.14},
    "corrupt": {"batch_id": "2026-12-13", "missing_rows": 0, "schema_invalid": True},
}


def fetch_batch(ctx: RunContext) -> StepResult:
    batch_id = str(ctx.params.get("batch_id", "latest"))
    missing = int(ctx.params.get("missing_rows", 0))
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Fetched batch {batch_id} (missing_rows={missing})",
        data={"batch_id": batch_id, "missing_rows": missing},
    )


def validate_schema(ctx: RunContext) -> StepResult:
    if ctx.params.get("schema_invalid"):
        return StepResult(
            outcome=Outcome.FAIL,
            summary="Schema check failed: required column 'event_ts' missing",
        )
    return StepResult(outcome=Outcome.PASS, summary="Schema matches expected contract")


def backfill_missing(ctx: RunContext) -> StepResult:
    missing = ctx.data("fetch_batch", "missing_rows")
    return StepResult(
        outcome=Outcome.INFO,
        summary=f"Backfilled {missing} missing rows from secondary source",
        data={"backfilled_rows": missing},
    )


def check_freshness(ctx: RunContext) -> StepResult:
    batch_id = ctx.data("fetch_batch", "batch_id")
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Batch {batch_id} meets freshness SLA",
    )


def check_distribution(ctx: RunContext) -> StepResult:
    drift = float(ctx.params.get("drift_score", 0.0))
    if drift >= 0.30:
        return StepResult(
            outcome=Outcome.FAIL,
            summary=f"Distribution drift {drift:.2f} exceeded hard limit (0.30)",
            data={"drift_score": drift},
        )
    if drift >= 0.10:
        return StepResult(
            outcome=Outcome.INFO,
            summary=f"Distribution drift {drift:.2f} exceeded advisory threshold (0.10)",
            data={"drift_score": drift},
        )
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Distribution drift {drift:.2f} within nominal bounds",
        data={"drift_score": drift},
    )


def publish_dataset(ctx: RunContext) -> StepResult:
    batch_id = ctx.data("fetch_batch", "batch_id")
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Published validated dataset for batch {batch_id}",
    )


def cleanup_staging(_: RunContext) -> StepResult:
    return StepResult(
        outcome=Outcome.PASS,
        summary="Removed temporary staging tables",
    )


def build_data_runner() -> GraphRunner:
    return GraphRunner([
        Step(id="fetch_batch", run=fetch_batch),
        Step(id="validate_schema", needs=("fetch_batch",), run=validate_schema),
        Step(
            id="backfill_missing",
            needs=("validate_schema",),
            when=lambda ctx: ctx.data("fetch_batch", "missing_rows", 0) > 0,
            run=backfill_missing,
        ),
        Step(id="check_freshness", needs=("backfill_missing",), run=check_freshness),
        Step(id="check_distribution", needs=("backfill_missing",), run=check_distribution),
        Step(
            id="publish_dataset",
            needs=("check_freshness", "check_distribution"),
            run=publish_dataset,
        ),
        Step(
            id="cleanup_staging",
            needs=("publish_dataset",),
            always_run=True,
            run=cleanup_staging,
        ),
    ])
