"""Example 3. Parallel ingestion, validation and quarantine.

  fetch_orders --> validate_orders --+
  fetch_users ---> validate_users ---+--> join_and_enrich
  fetch_inventory -------------------+          |
                                                |
                     +--------------------------+
                     v                          v
             publish_warehouse           quarantine_batch
                     |                          |
                     +----> cleanup_staging <---+
"""

from __future__ import annotations

from typing import Any

from ..models import Outcome, RunContext, Step, StepResult
from ..runner import GraphRunner

DATA_SCENARIOS: dict[str, dict[str, Any]] = {
    "clean": {"batch_id": "2026-12-13", "drift_score": 0.02},
    "drift": {"batch_id": "2026-12-13", "drift_score": 0.14},
    "corrupt": {"batch_id": "2026-12-13", "orders_invalid": True},
}


def fetch_orders(ctx: RunContext) -> StepResult:
    batch_id = str(ctx.params.get("batch_id", "latest"))
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Fetched orders feed ({batch_id})",
        data={"rows": 1200, "batch_id": batch_id},
    )


def fetch_users(ctx: RunContext) -> StepResult:
    batch_id = str(ctx.params.get("batch_id", "latest"))
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Fetched users feed ({batch_id})",
        data={"rows": 450},
    )


def fetch_inventory(ctx: RunContext) -> StepResult:
    batch_id = str(ctx.params.get("batch_id", "latest"))
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Fetched inventory snapshot ({batch_id})",
        data={"rows": 800},
    )


def validate_orders(ctx: RunContext) -> StepResult:
    if ctx.params.get("orders_invalid"):
        return StepResult(
            outcome=Outcome.FAIL,
            summary="Orders schema check failed: missing required 'order_id' column",
        )
    return StepResult(outcome=Outcome.PASS, summary="Orders feed schema valid")


def validate_users(_: RunContext) -> StepResult:
    return StepResult(outcome=Outcome.PASS, summary="Users feed schema valid")


def join_and_enrich(ctx: RunContext) -> StepResult:
    total = (
        ctx.data("fetch_orders", "rows", 0)
        + ctx.data("fetch_users", "rows", 0)
        + ctx.data("fetch_inventory", "rows", 0)
    )
    drift = float(ctx.params.get("drift_score", 0.0))
    if drift >= 0.10:
        return StepResult(
            outcome=Outcome.INFO,
            summary=f"Joined {total} rows (advisory drift={drift:.2f} >= 0.10)",
            data={"total_rows": total, "drift_score": drift},
        )
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Joined {total} rows (drift={drift:.2f})",
        data={"total_rows": total, "drift_score": drift},
    )


def publish_warehouse(ctx: RunContext) -> StepResult:
    batch_id = ctx.data("fetch_orders", "batch_id")
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Published enriched dataset for {batch_id} to warehouse",
    )


def quarantine_batch(ctx: RunContext) -> StepResult:
    batch_id = ctx.data("fetch_orders", "batch_id")
    return StepResult(
        outcome=Outcome.PASS,
        summary=f"Moved failed batch {batch_id} to quarantine bucket",
        data={"quarantined": True},
    )


def cleanup_staging(_: RunContext) -> StepResult:
    return StepResult(outcome=Outcome.PASS, summary="Dropped temporary staging tables")


def build_data_runner() -> GraphRunner:
    return GraphRunner([
        # Three independent root nodes (no shared root)
        Step(id="fetch_orders", run=fetch_orders),
        Step(id="fetch_users", run=fetch_users),
        Step(id="fetch_inventory", run=fetch_inventory),
        Step(id="validate_orders", needs=("fetch_orders",), run=validate_orders),
        Step(id="validate_users", needs=("fetch_users",), run=validate_users),
        Step(
            id="join_and_enrich",
            needs=("validate_orders", "validate_users", "fetch_inventory"),
            run=join_and_enrich,
        ),
        Step(id="publish_warehouse", needs=("join_and_enrich",), run=publish_warehouse),
        Step(
            id="quarantine_batch",
            needs=("join_and_enrich",),
            always_run=True,
            when=lambda ctx: ctx.any_failed(),
            run=quarantine_batch,
        ),
        Step(
            id="cleanup_staging",
            needs=("publish_warehouse", "quarantine_batch"),
            always_run=True,
            run=cleanup_staging,
        ),
    ])
