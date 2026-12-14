# dag-test-harness

Multi-stage test suites often accumulate ad-hoc flags, shared mutable state, and fragile `try/finally` blocks as branches, retries, and cleanup steps grow. `dag-test-harness` models each suite as a directed acyclic graph on Python's stdlib `graphlib.TopologicalSorter` with zero external runtime dependencies and `uv` project management.

- Building your own suite, contracts, observers, and JSON exports: [docs/extensibility.md](docs/extensibility.md)
- All four reference topologies and full CLI reference: [docs/examples.md](docs/examples.md)

## Outcomes and Data Flow

Each step receives a read-only **RunContext** (`ctx.params`, `ctx.outcome(id)`, `ctx.data(id, key)`) and returns an immutable **StepResult** (`outcome`, `summary`, `data`).

| Outcome | Blocks downstream? | Effect on `overall_outcome` | Typical use |
|---|---|---|---|
| `PASS` | No | `PASS` | Clean check pass |
| `INFO` | No | `INFO` (unless `FAIL`/`ERROR`) | Non-fatal advisory, fallback path, or healed retry |
| `FAIL` | Yes (transitive) | `FAIL` (unless `ERROR`) | Hard test or assertion failure |
| `ERROR` | Yes (transitive) | `ERROR` | Unhandled exception or contract violation |
| `SKIPPED` | Only with `skip_on_upstream_skip=True` | `SKIPPED` if all skipped | Gate returned `False` or upstream failed |

## Minimal Example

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

Also included: single-step retries (`max_attempts`), bounded multi-step sub-DAG loops (`loop_step`), inter-step JSON payloads (`StepResult.from_json`, `ctx.read_json`, `artifact_dir`), pluggable `RunObserver` hooks (`JsonlTraceObserver`), and versioned JSON reports (`report.to_json()`). See [docs/extensibility.md](docs/extensibility.md) for details.

## Quick Start

```bash
uv run dag-harness --list
uv run dag-harness --example data --graph
uv run dag-harness --example convergence --scenario healed --json
uv run python -m unittest discover -s tests -v
```

Sample output of `uv run dag-harness --example data --graph`:

```text
DAG (9 steps, 5 layers)
=======================
Layer 0 (roots) [parallel x3]
  ├── fetch_orders
  │     feeds: validate_orders
  ├── fetch_users
  │     feeds: validate_users
  └── fetch_inventory
        feeds: join_and_enrich
Layer 1 [parallel x2]
  ├── validate_orders
  │     needs: fetch_orders | feeds: join_and_enrich
  └── validate_users
        needs: fetch_users | feeds: join_and_enrich
Layer 2
  └── join_and_enrich
        needs: validate_orders, validate_users, fetch_inventory | feeds: publish_warehouse, quarantine_batch
Layer 3 [parallel x2]
  ├── publish_warehouse
  │     needs: join_and_enrich | feeds: cleanup_staging
  └── quarantine_batch  (gated; always_run)
        needs: join_and_enrich | feeds: cleanup_staging
Layer 4
  └── cleanup_staging  (always_run)
        needs: publish_warehouse, quarantine_batch
```

## Run a Custom Suite

```bash
uv run dag-harness --factory dag_harness.examples.json_suite:build_runner \
  --workers 2 --context-scope ancestors --artifacts artifacts --attempts --graph-after
```

The [JSON suite](docs/examples.md#custom-suite-with-json-artifacts) shows reusable step groups, persisted inter-step JSON, and retry diagnostics. See the [CLI reference](docs/examples.md#cli-reference) for all options.

## Repository Layout

| Path | Purpose |
|---|---|
| [`src/dag_harness/models.py`](src/dag_harness/models.py) | `Outcome`, `StepResult`, `RunContext`, `Step`, `RunObserver`, `RunReport` |
| [`src/dag_harness/runner.py`](src/dag_harness/runner.py) | `GraphRunner`, `GraphError`, `JsonlTraceObserver`, `loop_step` |
| [`src/dag_harness/render.py`](src/dag_harness/render.py) | `render_graph` terminal DAG renderer (static or with `RunReport`) |
| [`src/dag_harness/examples/`](src/dag_harness/examples/__init__.py) | Four reference DAG topologies (`device`, `release`, `data`, `convergence`) |
| [`src/dag_harness/cli.py`](src/dag_harness/cli.py) | `dag-harness` CLI entrypoint |
| [`docs/README.md`](docs/README.md) | Documentation index and starting orientation |
| [`docs/extensibility.md`](docs/extensibility.md) | Custom steps, data contracts, observers, and inter-step JSON |
| [`docs/examples.md`](docs/examples.md) | All four example DAGs, graph renderings, and full CLI reference |
| [`tests/test_runner.py`](tests/test_runner.py) | `unittest` suite |

## License

[MIT](LICENSE)
