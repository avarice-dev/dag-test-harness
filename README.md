# dag-test-harness

A minimal, zero-dependency, general-purpose Python DAG test harness built on stdlib `graphlib.TopologicalSorter` and managed with `uv`.

The core engine (`dag_harness.models`, `dag_harness.runner`) is completely domain-agnostic and extensible to any multi-stage test suite or validation workflow.

## Core Concepts

- **`Outcome` (`pass`, `info`, `fail`, `skipped`, `error`)**:
  - `PASS`: clear pass.
  - `INFO`: not a hard failure, but not a clean pass (e.g. advisory warning, fallback path taken, or converged after remediation). Does **not** block downstream stages by default, and surfaces in `RunReport.overall_outcome`.
  - `FAIL` / `ERROR`: blocking outcomes that transitively skip normal downstream stages while still allowing `always_run=True` stages (diagnostics, quarantine, reporting, cleanup) to execute.
- **Explicit data flow (`RunContext` + `StepResult`)**: each step returns an immutable `StepResult(outcome, summary, data={...})`. Downstream steps read upstream results via `ctx.outcome(step_id)` and `ctx.data(step_id, key)` instead of mutating shared globals.
- **Static validation**: `GraphRunner` validates missing dependencies, duplicate IDs, and cycles before executing a single step.
- **Control-flow primitives**:
  - `when=lambda ctx: ...` gates conditional stages.
  - `skip_on_upstream_skip=True` cascades gate skips cleanly through a chain without failing.
  - `max_attempts=N` handles single-step bounded retries.
  - `loop_step(body=..., max_iterations=N)` runs a bounded multi-step sub-DAG loop while keeping the outer graph strictly acyclic.
  - `max_workers > 1` executes independent ready frontier steps concurrently.
  - `trace_path=...` writes a per-step JSONL execution log.

## Included Examples (`src/dag_harness/examples/`)

Four distinct DAG topologies modeled on the exact same `GraphRunner`:

| Example | Topology Pattern | Module |
|---|---|---|
| `device` | Exclusive branch (`upgrade` XOR `downgrade`) + rejoin + diagnostics/teardown | `examples/device_validation.py` |
| `release` | 4-way parallel fan-out + approval gate + skip-propagation cascade | `examples/release_pipeline.py` |
| `data` | 3 independent parallel roots + multi-way join + `publish` vs. `quarantine` fork | `examples/data_pipeline.py` |
| `convergence` | Bounded multi-step loop (`apply` → `verify` → `remediate`, max 3 iterations) | `examples/convergence_loop.py` |

### Example DAG Shapes

**1. `device` — Exclusive branch + rejoin**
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

**2. `release` — Wide fan-out + gate + skip cascade**
```text
prepare
 ├──> lint
 ├──> unit_tests
 ├──> integration_tests
 └──> security_scan (may return INFO advisory)
        └──> approval_gate (when approved=True)
               └──> deploy_canary (skip_on_upstream_skip)
                      └──> canary_soak (skip_on_upstream_skip, max_attempts=2)
                             └──> promote_prod (skip_on_upstream_skip)
                                    └──> notify (always_run)
```

**3. `data` — Independent parallel roots + multi-way join + quarantine fork**
```text
fetch_orders    ──> validate_orders ──┐
fetch_users     ──> validate_users  ──┼──> join_and_enrich (may return INFO drift)
fetch_inventory ──────────────────────┘      ├──> publish_warehouse
                                             └──> quarantine_batch (always_run, when any_failed)
                                                    └──> cleanup_staging (always_run)
```

**4. `convergence` — Bounded multi-step loop (`loop_step`)**
```text
seed_environment
 └──> converge_loop (max_iterations=3; INFO if healed on retry, FAIL if exhausted)
        │   ┌─ inner DAG per iteration ──────────────────────────────┐
        │   │ apply_state ─> run_verification ─> remediate (on fail) │
        │   └────────────────────────────────────────────────────────┘
        └──> certify_result
               └──> archive_report (always_run)
```

## Quick Start

```bash
# List all examples and preset scenarios
uv run dag-harness --list

# Run each topology
uv run dag-harness --example device --scenario downgrade --workers 2
uv run dag-harness --example release --scenario dry_run
uv run dag-harness --example release --scenario advisory --workers 4
uv run dag-harness --example data --scenario corrupt --workers 3
uv run dag-harness --example convergence --scenario healed
uv run dag-harness --example convergence --scenario exhausted --trace /tmp/run.jsonl

# Run the unittest suite
uv run python -m unittest discover -s tests -v
```

## License

[MIT](LICENSE)
