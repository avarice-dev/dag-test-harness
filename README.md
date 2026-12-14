# dag-test-harness

A minimal, zero-dependency, general-purpose Python DAG test harness built on stdlib `graphlib.TopologicalSorter` and managed with `uv`.

The core engine (`dag_harness.models`, `dag_harness.runner`) is completely domain-agnostic and extensible to any multi-stage test suite or validation workflow.

## Core Concepts

- **`Outcome` (`pass`, `info`, `fail`, `skipped`, `error`)**:
  - `PASS`: clear pass.
  - `INFO`: not a hard failure, but not a clean pass (e.g. advisory warning, fallback path taken, or soft threshold exceeded). Does **not** block downstream stages by default, and surfaces in `RunReport.overall_outcome`.
  - `FAIL` / `ERROR`: blocking outcomes that skip normal downstream stages while still allowing `always_run=True` stages (diagnostics, reporting, cleanup) to execute.
- **Explicit data flow (`RunContext` + `StepResult`)**: each step returns an immutable `StepResult(outcome, summary, data={...})`. Downstream steps read upstream results via `ctx.outcome(step_id)` and `ctx.data(step_id, key)` instead of mutating shared globals.
- **Static validation**: `GraphRunner` validates missing dependencies, duplicate IDs, and cycles before executing a single step.
- **Branching, retries, and parallelism**:
  - `when=lambda ctx: ...` gates conditional stages.
  - `skip_on_upstream_skip=True` propagates gate skips cleanly when needed.
  - `max_attempts=N` handles bounded retries without introducing cycles.
  - `max_workers > 1` executes independent ready frontier steps concurrently.
  - `trace_path=...` writes a per-step JSONL execution log.

## Included Examples (`src/dag_harness/examples/`)

Three different domains modeled on the exact same `GraphRunner`:

| Example | Module | What it models |
|---|---|---|
| `device` | `examples/device_validation.py` | Hardware/OS validation: device probe → conditional OS upgrade or downgrade → boot verify → software deploy → parallel functional & telemetry checks → diagnostics on fail/info → always-run teardown |
| `release` | `examples/release_pipeline.py` | CI/CD release validation: lint/typecheck → parallel unit, integration, and security scan (`INFO` advisory) → build → conditional staging deploy → smoke test (`skip_on_upstream_skip`, retries) → always-run summary report |
| `data` | `examples/data_pipeline.py` | Data quality pipeline: fetch batch → schema validation → conditional backfill (`INFO`) → parallel freshness & distribution drift checks (`INFO` vs `FAIL`) → dataset publish → always-run staging cleanup |

### Example DAG Shapes

**`device` (`examples/device_validation.py`)**
```text
probe_device
 ├──> upgrade_os   (when os_action == "upgrade", max_attempts=2)
 └──> downgrade_os (when os_action == "downgrade", max_attempts=2, may return INFO)
        └──> verify_os_ready (max_attempts=2)
               └──> deploy_software
                      ├──> check_functional
                      └──> check_telemetry (may return INFO)
                             └──> collect_diagnostics (always_run, when fail or info)
                                    └──> teardown_device (always_run)
```

**`release` (`examples/release_pipeline.py`)**
```text
lint_and_typecheck
 ├──> unit_tests
 ├──> integration_tests
 └──> security_scan (may return INFO advisory)
        └──> build_artifact
               └──> deploy_staging (when deploy_staging=True)
                      └──> smoke_test (skip_on_upstream_skip, max_attempts=2)
                             └──> publish_summary (always_run)
```

**`data` (`examples/data_pipeline.py`)**
```text
fetch_batch
 └──> validate_schema
        └──> backfill_missing (when missing_rows > 0, returns INFO)
               ├──> check_freshness
               └──> check_distribution (INFO on soft drift, FAIL on hard breach)
                      └──> publish_dataset
                             └──> cleanup_staging (always_run)
```

## Quick Start

```bash
# List all examples and preset scenarios
uv run dag-harness --list

# Run examples across domains
uv run dag-harness --example device --scenario upgrade
uv run dag-harness --example device --scenario downgrade --workers 2
uv run dag-harness --example release --scenario advisory --workers 3
uv run dag-harness --example release --scenario dry_run
uv run dag-harness --example data --scenario drift --workers 2
uv run dag-harness --example data --scenario corrupt --trace /tmp/run.jsonl

# Run the unittest suite
uv run python -m unittest discover -s tests -v
```

## License

[MIT](LICENSE)
