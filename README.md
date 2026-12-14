# dag-test-harness

Multi-stage test suites often accumulate ad-hoc flags, shared mutable state, and fragile `try/finally` blocks as branches, retries, and cleanup steps grow. `dag-test-harness` models each suite as a directed acyclic graph on Python's stdlib `graphlib.TopologicalSorter` with zero external runtime dependencies and `uv` project management.

## Outcomes and Data Flow

Every step receives a read-only **RunContext** (`ctx.params`, `ctx.outcome(id)`, `ctx.data(id, key)`) and returns an immutable **StepResult** (`outcome`, `summary`, `data`).

| Outcome | Blocks downstream? | Effect on `RunReport.overall_outcome` | Typical use |
|---|---|---|---|
| `PASS` | No | `PASS` (if no higher-severity outcome) | Clean check pass |
| `INFO` | No | `INFO` (if no `FAIL`/`ERROR`) | Non-fatal advisory, fallback path, or healed retry |
| `FAIL` | Yes (transitive) | `FAIL` (if no `ERROR`) | Hard test or assertion failure |
| `ERROR` | Yes (transitive) | `ERROR` | Unhandled exception in a step or gate |
| `SKIPPED` | Only if `skip_on_upstream_skip=True` | `SKIPPED` only if every step skipped | Gate returned `False` or upstream failed |

## Control-Flow Primitives

| Primitive | Scope | Behavior |
|---|---|---|
| `needs=("a", "b")` | `Step` | Declares upstream dependencies; `GraphRunner` rejects missing IDs, duplicates, and cycles before running |
| `when=lambda ctx: ...` | `Step` | Skips the step when `False` without marking it failed |
| `skip_on_upstream_skip=True` | `Step` | Cascades an upstream gate skip down a chain without failing the run |
| `always_run=True` | `Step` | Runs even after upstream `FAIL`/`ERROR` (teardown, diagnostics, quarantine, notifications) |
| `max_attempts=N` | `Step` | Bounded single-step retries on blocking outcomes |
| `loop_step(body=..., max_iterations=N)` | `runner` | Bounded multi-step sub-DAG loop (`PASS` on try 1, `INFO` if healed on retry, `FAIL` if exhausted) while keeping the outer graph acyclic |
| `max_workers=N` | `GraphRunner.run` | Runs independent ready frontier steps concurrently (`ThreadPoolExecutor`) |
| `trace_path=Path(...)` | `GraphRunner.run` | Appends one JSON record per completed step (JSONL) |

```python
from dag_harness import GraphRunner, Outcome, Step, StepResult

runner = GraphRunner([
    Step(id="probe", run=lambda ctx: StepResult(Outcome.PASS, data={"ready": True})),
    Step(
        id="check",
        needs=("probe",),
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

Four distinct graph shapes are bundled under [`src/dag_harness/examples/`](src/dag_harness/examples/__init__.py) using the same `GraphRunner`:

| Example | Topology | Source |
|---|---|---|
| `device` | Exclusive branch (`upgrade` XOR `downgrade`) + rejoin + diagnostics/teardown | [device_validation.py](src/dag_harness/examples/device_validation.py) |
| `release` | 4-way parallel fan-out + approval gate + skip-propagation cascade | [release_pipeline.py](src/dag_harness/examples/release_pipeline.py) |
| `data` | 3 independent parallel roots + multi-way join + `publish` vs. `quarantine` fork | [data_pipeline.py](src/dag_harness/examples/data_pipeline.py) |
| `convergence` | Bounded multi-step loop (`apply` → `verify` → `remediate`, max 3 iterations) | [convergence_loop.py](src/dag_harness/examples/convergence_loop.py) |

### 1. `device` — Exclusive Branch and Rejoin

```mermaid
flowchart LR
    probe["probe_device"] --> up["upgrade_os (when upgrade)"]
    probe --> down["downgrade_os (when downgrade / INFO)"]
    up --> verify["verify_os_ready (retries)"]
    down --> verify
    verify --> deploy["deploy_software"]
    deploy --> func["check_functional"]
    deploy --> telem["check_telemetry (INFO)"]
    func --> diag["collect_diagnostics (always_run, fail|info)"]
    telem --> diag
    diag --> tear["teardown_device (always_run)"]
```

### 2. `release` — Wide Fan-Out, Gate, and Skip Cascade

```mermaid
flowchart LR
    prep["prepare"] --> lint["lint"]
    prep --> unit["unit_tests"]
    prep --> integ["integration_tests"]
    prep --> sec["security_scan (INFO)"]
    lint --> gate["approval_gate (when approved)"]
    unit --> gate
    integ --> gate
    sec --> gate
    gate --> canary["deploy_canary (skip cascade)"]
    canary --> soak["canary_soak (skip cascade, retries)"]
    soak --> prod["promote_prod (skip cascade)"]
    prod --> notify["notify (always_run)"]
```

### 3. `data` — Independent Parallel Roots and Quarantine Fork

```mermaid
flowchart LR
    fo["fetch_orders"] --> vo["validate_orders"]
    fu["fetch_users"] --> vu["validate_users"]
    fi["fetch_inventory"] --> join["join_and_enrich (INFO drift)"]
    vo --> join
    vu --> join
    join --> pub["publish_warehouse"]
    join --> quar["quarantine_batch (always_run, when failed)"]
    pub --> clean["cleanup_staging (always_run)"]
    quar --> clean
```

### 4. `convergence` — Bounded Multi-Step Loop (`loop_step`)

```mermaid
flowchart LR
    seed["seed_environment"] --> loop["converge_loop (max 3 iterations)"]
    subgraph inner ["Inner DAG per iteration"]
        apply["apply_state"] --> ver["run_verification"]
        ver --> rem["remediate (always_run, when failed)"]
    end
    loop -.-> inner
    loop --> cert["certify_result"]
    cert --> arch["archive_report (always_run)"]
```

## Quick Start and CLI Reference

```bash
# List examples and preset scenarios (* marks default)
uv run dag-harness --list

# Run examples
uv run dag-harness --example device --scenario downgrade --workers 2
uv run dag-harness --example release --scenario dry_run
uv run dag-harness --example data --scenario corrupt --workers 3
uv run dag-harness --example convergence --scenario healed --trace /tmp/run.jsonl

# Run the unittest suite
uv run python -m unittest discover -s tests -v
```

`uv run dag-harness --help`:

```text
usage: dag-harness [-h] [--list] [--example {convergence,data,device,release}]
                   [--scenario SCENARIO] [--workers WORKERS] [--trace TRACE]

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
| [`src/dag_harness/models.py`](src/dag_harness/models.py) | `Outcome`, `StepResult`, `RunContext`, `Step`, `RunReport` |
| [`src/dag_harness/runner.py`](src/dag_harness/runner.py) | `GraphRunner`, `GraphError`, `loop_step` |
| [`src/dag_harness/examples/`](src/dag_harness/examples/__init__.py) | Four example DAG topologies (`device`, `release`, `data`, `convergence`) |
| [`src/dag_harness/cli.py`](src/dag_harness/cli.py) | `dag-harness` CLI entrypoint |
| [`tests/test_runner.py`](tests/test_runner.py) | `unittest` suite covering validation, semantics, and all examples |

## License

[MIT](LICENSE)
