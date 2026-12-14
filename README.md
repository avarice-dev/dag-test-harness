# dag-test-harness

Multi-stage test suites often accumulate ad-hoc flags, shared mutable state, and fragile `try/finally` blocks as branches, retries, and cleanup steps grow. `dag-test-harness` models each suite as a directed acyclic graph on Python's stdlib `graphlib.TopologicalSorter` with zero external runtime dependencies and `uv` project management.

[Build your own suite and view graph output](docs/your-own-suite.md) · [Bundled examples](docs/examples.md) · [CLI reference](docs/cli.md)

## Outcomes and Data Flow

Each step receives a read-only **RunContext** (`ctx.params`, `ctx.outcome(id)`, `ctx.data(id, key)`) and returns an immutable **StepResult** (`outcome`, `summary`, `data`).

| Outcome | Blocks downstream? | Effect on `overall_outcome` | Typical use |
|---|---|---|---|
| `PASS` | No | `PASS` | Clean check pass |
| `INFO` | No | `INFO` (unless `FAIL`/`ERROR`) | Non-fatal advisory, fallback path, or healed retry |
| `FAIL` | Yes (transitive) | `FAIL` (unless `ERROR`) | Hard test or assertion failure |
| `ERROR` | Yes (transitive) | `ERROR` | Unhandled exception or contract violation |
| `SKIPPED` | Propagates upstream failures, otherwise follows `skip_on_upstream_skip` | `SKIPPED` if all skipped | Gate returned `False` or upstream failed |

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

## Quick Start

```bash
uv run dag-harness dag_harness.examples.json_suite:build_runner --graph-after
uv run python -m unittest discover -s tests -v
```

## Scope and Non-Goals

The harness schedules Python steps in one process. Suites supply their own integrations and execution policies. See the [extension guide](docs/extensibility.md#non-goals) for the full scope.

## Repository Layout

| Path | Purpose |
|---|---|
| [`src/dag_harness/models.py`](src/dag_harness/models.py) | `Outcome`, `StepResult`, `RunContext`, `Step`, `RunEvent`, `SkipReason`, `RunReport` |
| [`src/dag_harness/runner.py`](src/dag_harness/runner.py) | `GraphRunner`, `GraphError`, `JsonlTraceObserver`, `loop_step` |
| [`src/dag_harness/_artifacts.py`](src/dag_harness/_artifacts.py) | Artifact naming and atomic publication |
| [`src/dag_harness/render.py`](src/dag_harness/render.py) | `render_graph` terminal DAG renderer (static or with `RunReport`) |
| [`src/dag_harness/examples/`](src/dag_harness/examples/__init__.py) | Reference pipelines and the JSON suite |
| [`src/dag_harness/cli.py`](src/dag_harness/cli.py) | `dag-harness` CLI entrypoint |
| [`docs/README.md`](docs/README.md) | Documentation index and starting orientation |
| [`tests/`](tests/) | `unittest` suite |

## License

[MIT](LICENSE)
