# dag-test-harness

Multi-stage test suites often accumulate ad-hoc flags, shared mutable state, and fragile `try/finally` blocks as branches, retries, and cleanup steps grow. `dag-test-harness` models each suite as a directed acyclic graph on Python's stdlib `graphlib.TopologicalSorter` with zero external runtime dependencies and `uv` project management.

The core engine is domain-agnostic; for writing custom pipelines, contracts, observers, and JSON exports, see [docs/extensibility.md](docs/extensibility.md).

## Outcomes and Data Flow

Every step receives a read-only **RunContext** (`ctx.params`, `ctx.outcome(id)`, `ctx.data(id, key)`) and returns an immutable **StepResult** (`outcome`, `summary`, `data`).

| Outcome | Blocks downstream? | Effect on `RunReport.overall_outcome` | Typical use |
|---|---|---|---|
| `PASS` | No | `PASS` (if no higher-severity outcome) | Clean check pass |
| `INFO` | No | `INFO` (if no `FAIL`/`ERROR`) | Non-fatal advisory, fallback path, or healed retry |
| `FAIL` | Yes (transitive) | `FAIL` (if no `ERROR`) | Hard test or assertion failure |
| `ERROR` | Yes (transitive) | `ERROR` | Unhandled exception or contract violation |
| `SKIPPED` | Only if `skip_on_upstream_skip=True` | `SKIPPED` only if every step skipped | Gate returned `False` or upstream failed |

## Control-Flow and Extensibility Primitives

| Primitive | Scope | Behavior |
|---|---|---|
| `needs=("a", "b")` | `Step` | Declares upstream dependencies; `GraphRunner` rejects missing IDs, duplicates, and cycles before running |
| `produces` / `consumes` | `Step` | Static ancestor/key contract check at graph build time + runtime output check on `PASS`/`INFO` |
| `when=lambda ctx: ...` | `Step` | Skips the step when `False` without marking it failed |
| `skip_on_upstream_skip=True` | `Step` | Cascades an upstream gate skip down a chain without failing the run |
| `always_run=True` | `Step` | Runs even after upstream `FAIL`/`ERROR` (teardown, diagnostics, quarantine, notifications) |
| `max_attempts=N` | `Step` | Bounded single-step retries on blocking outcomes |
| `loop_step(body=..., max_iterations=N)` | `runner` | Bounded multi-step sub-DAG loop (`PASS` on try 1, `INFO` if healed on retry, `FAIL` if exhausted) while keeping the outer graph acyclic |
| `observers=[...]` / `trace_path` | `GraphRunner.run` | Pluggable `RunObserver` hooks (`on_step_start`, `on_step_end`) and built-in `JsonlTraceObserver` |
| `max_workers=N` | `GraphRunner.run` | Runs independent ready frontier steps concurrently (`ThreadPoolExecutor`) |
| `report.to_json()` / `runner.to_dict()` | `RunReport` / `GraphRunner` | Versioned JSON run reports (`schema_version = "1"`) and static topology export |
| `runner.render_graph(report=None)` | `GraphRunner` / `render` | Layered ASCII terminal graph of static topology or live `RunReport` outcomes |

```python
from dag_harness import GraphRunner, Outcome, Step, StepResult

runner = GraphRunner([
    Step(
        id="probe",
        produces=("ready",),
        run=lambda ctx: StepResult(Outcome.PASS, data={"ready": True}),
    ),
    Step(
        id="check",
        needs=("probe",),
        consumes=(("probe", "ready"),),
        when=lambda ctx: ctx.data("probe", "ready", False),
        run=lambda ctx: StepResult(Outcome.INFO, "advisory threshold exceeded"),
    ),
    Step(
        id="cleanup",
        needs=("check",),
        always_run=True,
        run=lambda ctx: StepResult(Outcome.PASS, f"done (failed={ctx.any_failed()})"),
    ),
])

report = runner.run(max_workers=2)
print(report.overall_outcome)  # Outcome.INFO
```

## Example Topologies

Four reference pipelines are bundled under [`src/dag_harness/examples/`](src/dag_harness/examples/__init__.py) to demonstrate distinct graph shapes on the same `GraphRunner`:

| Example | Topology | Source |
|---|---|---|
| `device` | Exclusive branch (`upgrade` XOR `downgrade`) + rejoin + diagnostics/teardown | [device_validation.py](src/dag_harness/examples/device_validation.py) |
| `release` | 4-way parallel fan-out + approval gate + skip-propagation cascade | [release_pipeline.py](src/dag_harness/examples/release_pipeline.py) |
| `data` | 3 independent parallel roots + multi-way join + `publish` vs. `quarantine` fork | [data_pipeline.py](src/dag_harness/examples/data_pipeline.py) |
| `convergence` | Bounded multi-step loop (`apply` → `verify` → `remediate`, max 3 iterations) | [convergence_loop.py](src/dag_harness/examples/convergence_loop.py) |

### 1. `device` — Exclusive Branch and Rejoin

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

### 2. `release` — Wide Fan-Out, Gate, and Skip Cascade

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

### 3. `data` — Independent Parallel Roots and Quarantine Fork

```text
fetch_orders    ──> validate_orders ──┐
fetch_users     ──> validate_users  ──┼──> join_and_enrich (may return INFO drift)
fetch_inventory ──────────────────────┘      ├──> publish_warehouse
                                             └──> quarantine_batch (always_run, when any_failed)
                                                    └──> cleanup_staging (always_run)
```

### 4. `convergence` — Bounded Multi-Step Loop (`loop_step`)

```text
seed_environment
 └──> converge_loop (max_iterations=3; INFO if healed on retry, FAIL if exhausted)
        │   ┌─ inner DAG per iteration ──────────────────────────────┐
        │   │ apply_state ─> run_verification ─> remediate (on fail) │
        │   └────────────────────────────────────────────────────────┘
        └──> certify_result
               └──> archive_report (always_run)
```

## Quick Start and CLI Reference

```bash
# List examples and preset scenarios (* marks default)
uv run dag-harness --list

# Render a suite's DAG topology to the terminal without running it
uv run dag-harness --example data --graph

# Run examples
uv run dag-harness --example device --scenario downgrade --workers 2
uv run dag-harness --example release --scenario dry_run
uv run dag-harness --example data --scenario corrupt --workers 3 --json
uv run dag-harness --example convergence --scenario healed --trace /tmp/run.jsonl

# Run the unittest suite
uv run python -m unittest discover -s tests -v
```

`uv run dag-harness --help`:

```text
usage: dag-harness [-h] [--list] [--example {convergence,data,device,release}]
                   [--scenario SCENARIO] [--workers WORKERS] [--trace TRACE]
                   [--graph] [--json]

Run example graphlib-based DAG test pipelines.

options:
  -h, --help            show this help message and exit
  --list                List available examples and scenarios and exit
  --example {convergence,data,device,release}
                        Example pipeline to run (default: device)
  --scenario SCENARIO   Preset scenario for the selected example (defaults to
                        each example's showcase scenario)
  --workers WORKERS     Max concurrent workers for independent stages
                        (default: 1)
  --trace TRACE         Optional path to write per-step JSONL execution trace
  --graph               Render the DAG topology for the selected example to
                        the terminal and exit
  --json                Emit the final RunReport as JSON to stdout
```

`uv run dag-harness --list`:

```text
  convergence  scenarios: exhausted, first_try, healed*
  data         scenarios: clean, corrupt, drift*
  device       scenarios: downgrade, fail, happy, info, upgrade*
  release      scenarios: advisory*, dry_run, fail, promote
```

Exit code is `0` for `PASS`, `INFO`, and `SKIPPED`, and `1` for `FAIL` or `ERROR`.

## Repository Layout

| Path | Purpose |
|---|---|
| [`src/dag_harness/models.py`](src/dag_harness/models.py) | `Outcome`, `StepResult`, `RunContext`, `Step`, `RunObserver`, `RunReport` |
| [`src/dag_harness/runner.py`](src/dag_harness/runner.py) | `GraphRunner`, `GraphError`, `JsonlTraceObserver`, `loop_step` |
| [`src/dag_harness/render.py`](src/dag_harness/render.py) | `render_graph` layered terminal DAG renderer (static or annotated with `RunReport`) |
| [`src/dag_harness/examples/`](src/dag_harness/examples/__init__.py) | Four reference DAG topologies (`device`, `release`, `data`, `convergence`) |
| [`src/dag_harness/cli.py`](src/dag_harness/cli.py) | `dag-harness` CLI entrypoint |
| [`docs/extensibility.md`](docs/extensibility.md) | Guide to custom steps, data contracts, observers, and JSON exports |
| [`tests/test_runner.py`](tests/test_runner.py) | `unittest` suite covering validation, contracts, observers, and all examples |

## License

[MIT](LICENSE)
