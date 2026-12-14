# dag-test-harness

A minimal, zero-dependency, general-purpose Python DAG test harness built on stdlib `graphlib.TopologicalSorter` and managed with `uv`.

The core engine (`dag_harness.models`, `dag_harness.runner`) is completely domain-agnostic and extensible to any multi-stage workflow or test suite. Included in `dag_harness.sample` is an illustrative example pipeline (probing a device, conditionally running an OS upgrade or downgrade, deploying software, running parallel checks, collecting diagnostics on non-pass outcomes, and always running teardown).

## Concepts

- **`Outcome` (`pass`, `info`, `fail`, `skipped`, `error`)**:
  - `PASS`: clear pass.
  - `INFO`: not a hard failure, but not a clean pass (e.g. advisory threshold exceeded or fallback recovery path used). Does **not** block downstream stages by default, and surfaces in the final `RunReport.overall_outcome`.
  - `FAIL` / `ERROR`: blocking outcomes that skip normal downstream stages while still allowing `always_run=True` stages (diagnostics/teardown) to execute.
- **Explicit data flow (`RunContext` + `StepResult`)**: each step returns an immutable `StepResult(outcome, summary, data={...})`. Downstream steps read upstream results via `ctx.outcome(step_id)` and `ctx.data(step_id, key)` instead of mutating shared globals.
- **Static validation**: `GraphRunner` validates missing dependencies, duplicate IDs, and cycles before executing a single step.
- **Branching, retries, and parallelism**:
  - `when=lambda ctx: ...` gates conditional stages (such as OS upgrade vs. downgrade).
  - `max_attempts=N` handles bounded retries without introducing cycles.
  - `max_workers > 1` executes independent ready frontier steps concurrently.
  - `trace_path=...` writes a per-step JSONL execution log.

## Sample Pipeline Graph

```text
probe_device
 ├──> upgrade_os   (when os_action == "upgrade")
 └──> downgrade_os (when os_action == "downgrade")
        └──> verify_os_ready
               └──> deploy_software
                      ├──> check_functional
                      └──> check_telemetry
                             └──> collect_diagnostics (always_run, when fail or info)
                                    └──> teardown_device (always_run)
```

## Quick Start

```bash
# Run the sample pipeline with preset scenarios
uv run dag-harness --scenario upgrade
uv run dag-harness --scenario downgrade --workers 2
uv run dag-harness --scenario info
uv run dag-harness --scenario fail --trace /tmp/run.jsonl

# Run the unittest suite
uv run python -m unittest discover -s tests -v
```

## License

[MIT](LICENSE)
