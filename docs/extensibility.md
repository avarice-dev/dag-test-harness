# Extending dag-test-harness

The core engine ([`models.py`](../src/dag_harness/models.py) and [`runner.py`](../src/dag_harness/runner.py)) is domain-agnostic. The pipelines under [`src/dag_harness/examples/`](../src/dag_harness/examples/__init__.py) are purely reference examples — your own suite only imports from `dag_harness`.

## 1. Define Steps and Data Contracts

Declare `produces` and `consumes` on `Step` to turn implicit dict lookups into checked contracts:

- **Static validation (`GraphRunner.validate`)**: fails before any step runs if a `consumes=(src_id, key)` entry points to a non-ancestor or to a key missing from `src.produces`.
- **Runtime enforcement**: if a step returns `PASS` or `INFO` without every key listed in `produces`, the runner converts the result to `Outcome.ERROR` and blocks downstream steps.

```python
from dag_harness import GraphRunner, Outcome, RunContext, Step, StepResult

def fetch_target(ctx: RunContext) -> StepResult:
    return StepResult(
        outcome=Outcome.PASS,
        summary="Resolved target endpoint",
        data={"endpoint": ctx.params["endpoint"], "version": "3.1"},
    )

def run_probe(ctx: RunContext) -> StepResult:
    endpoint = ctx.data("fetch_target", "endpoint")
    return StepResult(outcome=Outcome.PASS, summary=f"Probed {endpoint}")

runner = GraphRunner([
    Step(id="fetch_target", produces=("endpoint", "version"), run=fetch_target),
    Step(
        id="run_probe",
        needs=("fetch_target",),
        consumes=(("fetch_target", "endpoint"),),
        run=run_probe,
    ),
])
```

## 2. Build Custom Control Flow

| Pattern | How to wire it |
|---|---|
| **Exclusive branch** | Two steps with the same `needs` and mutually exclusive `when` predicates; rejoin at a downstream step listing both in `needs`. |
| **Skip cascade** | Put `when` on a gate step, then set `skip_on_upstream_skip=True` on every step in the gated chain. |
| **Always-run cleanup / diagnostics** | Set `always_run=True` (optionally combined with `when=lambda ctx: ctx.any_failed() or ctx.any_info()`). |
| **Flaky single step** | Set `max_attempts=N`; retries stop as soon as the outcome is non-blocking (`PASS` or `INFO`). |
| **Multi-step retry / remediation loop** | Wrap an inner `list[Step]` in `loop_step(id=..., body=..., max_iterations=N, until=...)`. Each iteration receives `iteration`, `max_iterations`, and `prev_report` in `ctx.params`. |
| **Parallel frontier execution** | Pass `max_workers=N` to `runner.run(...)`. Steps with satisfied `needs` run concurrently with isolated `RunContext` snapshots. |

## 3. Attach Lifecycle Observers (`RunObserver`)

Pass one or more observers to `runner.run(observers=[...])` for live progress output, metrics, JUnit/HTML export, or custom persistence without modifying `GraphRunner`:

```python
from dag_harness import Step, StepResult

class ConsoleObserver:
    def on_step_start(self, step: Step) -> None:
        print(f"-> {step.id}")

    def on_step_end(self, step: Step, result: StepResult) -> None:
        print(f"<- {step.id}: {result.outcome.value} ({result.duration_ms:.1f}ms)")

report = runner.run(observers=[ConsoleObserver()])
```

For append-only JSONL traces, use the built-in `JsonlTraceObserver(Path(...))` or pass `trace_path=Path(...)` directly to `runner.run(...)`.

## 4. Inter-Step JSON Payloads and Exports

Steps can produce and consume structured JSON directly (in memory or persisted on disk for external CLI tools and post-mortem debugging):

- **Produce JSON from external tools or files**: `StepResult.from_json(Outcome.PASS, stdout_or_path, summary=...)` parses a JSON string or file path into `StepResult.data`.
- **Persist per-step JSON artifacts**: pass `artifact_dir=Path("artifacts")` to `runner.run(...)` (or `--artifacts` on the CLI). Every non-skipped step's `data` is validated as JSON-serializable and written to `<artifact_dir>/<step_id>.json` (non-serializable values fail fast as `Outcome.ERROR`).
- **Consume upstream JSON**: downstream steps read `ctx.read_json("upstream_id")` (reads the persisted JSON file when `artifact_dir` is set, or round-trips JSON in memory) or pass `ctx.artifact_path("upstream_id")` directly to a subprocess.

```python
from pathlib import Path
from dag_harness import GraphRunner, Outcome, RunContext, Step, StepResult

def probe(_: RunContext) -> StepResult:
    # e.g., stdout from an external CLI probe
    return StepResult.from_json(Outcome.PASS, '{"target": "node-1", "score": 98}')

def verify(ctx: RunContext) -> StepResult:
    payload = ctx.read_json("probe")
    json_file = ctx.artifact_path("probe")  # <artifact_dir>/probe.json when set
    return StepResult(Outcome.PASS, f"verified {payload['target']} from {json_file}")

runner = GraphRunner([
    Step(id="probe", produces=("target", "score"), run=probe),
    Step(id="verify", needs=("probe",), consumes=(("probe", "target"),), run=verify),
])
report = runner.run(artifact_dir=Path("/tmp/run-artifacts"))
```

Both the static graph topology and the final run report also serialize cleanly:

- **Terminal graph rendering**: `print(runner.render_graph())` prints the layered static DAG topology (with parallel frontier counts, gates, retries, and `produces`/`consumes` tags); `print(runner.render_graph(report))` overlays each step's `[PASS]`/`[INFO]`/`[FAIL]`/`[SKIPPED]`/`[ERROR]` outcome and duration.
- **Graph topology**: `runner.to_dict()` exports every step's `id`, `needs`, flags, `produces`, and `consumes` (useful for external visualizers, docs generation, or CI diffing).
- **Run report**: `report.to_dict()`, `report.to_json(indent=2)`, and `report.write_json(Path("report.json"))` emit a versioned payload (`schema_version = "1"`):

```json
{
  "schema_version": "1",
  "overall_outcome": "info",
  "execution_order": ["fetch_target", "run_probe"],
  "steps": {
    "fetch_target": {
      "outcome": "pass",
      "summary": "Resolved target endpoint",
      "data": {"endpoint": "https://example.invalid", "version": "3.1"},
      "attempts": 1,
      "duration_ms": 0.12
    }
  }
}
```

## 5. Replacing the Bundled Examples

The `examples/` package is not imported by `models.py` or `runner.py`. To adopt this harness in your own repository:

1. Keep `dag_harness.models` and `dag_harness.runner` (or depend on `dag-test-harness` as a package).
2. Write your own step modules returning `StepResult` with `produces`/`consumes` contracts.
3. Wire your own CLI or `unittest` runner around `GraphRunner(...).run(...)`.
