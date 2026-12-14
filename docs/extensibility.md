# Extending dag-test-harness

The core engine ([`models.py`](../src/dag_harness/models.py) and [`runner.py`](../src/dag_harness/runner.py)) is domain-agnostic. The pipelines under [`src/dag_harness/examples/`](../src/dag_harness/examples/__init__.py) are purely reference examples — your own suite only imports from `dag_harness`.

## 1. Define Steps and Data Contracts

Declare `produces` and `consumes` on `Step` to turn implicit dict lookups into checked contracts:

- **Static validation (`GraphRunner.validate`)**: fails before any step runs if a `consumes=(src_id, key)` entry points to a non-ancestor or to a key outside the producer's declared outputs when it declares `produces`.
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
| **Parallel execution** | Pass `max_workers=N, context_scope="ancestors"` to `runner.run(...)`. As each step finishes, the runner can release its dependents while work continues on other branches. |

In ancestor scope, step bodies and gates see only results from their declared transitive dependencies. This includes status helpers such as `ctx.any_failed()` and artifact access. Give cleanup or summary nodes dependencies on every branch they inspect. The default `context_scope="completed"` preserves the previous behavior, including ready batches and visibility into other results already available when the context was created. Inner loops inherit the scope.

## 3. Attach Lifecycle Observers (`RunObserver`)

Pass one or more observers to `runner.run(observers=[...])` for top-level step progress on the scheduler thread.

```python
from dag_harness import Step, StepResult

class ConsoleObserver:
    def on_step_start(self, step: Step) -> None:
        print(f"-> {step.id}")

    def on_step_end(self, step: Step, result: StepResult) -> None:
        print(f"<- {step.id}: {result.outcome.value} ({result.duration_ms:.1f}ms)")

report = runner.run(observers=[ConsoleObserver()])
```

Use `trace_path=Path(...)` for a JSONL file with one record per completed top-level step. Each run opens its trace file for writing.

Use `on_event` to observe individual attempts and final outcomes for nested steps. Events have a step path and loop iteration numbers from outermost to innermost. Callbacks run synchronously on the executing thread and can overlap across steps, so synchronize any shared state they update. A subscriber exception stops new callback invocations and is raised to the caller after scheduling and cleanup finish. Calls already in flight can complete.

```python
from dag_harness import RunEvent

def log_attempt(event: RunEvent) -> None:
    if event.kind == "attempt_finished":
        print(f"{'/'.join(event.step_path)} attempt {event.attempt}: {event.outcome.value}")

report = runner.run(on_event=log_attempt, include_attempts=True)
```

## 4. Inter-Step JSON Payloads and Exports

Steps can produce and consume structured JSON directly (in memory or persisted on disk for external CLI tools and post-mortem debugging):

- **Produce JSON from external tools or files**: `StepResult.from_json(Outcome.PASS, stdout_or_path, summary=...)` parses a JSON string or file path into `StepResult.data`.
- **Persist per-step JSON artifacts.** Pass a parent directory as `artifact_dir=Path("artifacts")` or `--artifacts`. Each run gets a unique child directory, available as `report.artifact_dir` and in CLI output. For normal IDs it contains `<step_id>.json`. Use `ctx.artifact_path(step_id)` for IDs that require filename encoding. Update scripts that assumed a flat layout to use the reported run directory.
- **Publish final payloads.** Each non-skipped top-level step publishes its final serializable payload atomically. Serialization errors become `ERROR` and are eligible for configured retries. Publication errors become `ERROR` without calling the step again. Inner loops continue to expose their results in the loop report.
- **Consume upstream JSON**: downstream steps read `ctx.read_json("upstream_id")` (reads the current run's persisted JSON when available, or round-trips a completed step's data in memory) or pass `ctx.artifact_path("upstream_id")` directly to a subprocess.

```python
from pathlib import Path
from dag_harness import GraphRunner, Outcome, RunContext, Step, StepResult

def probe(_: RunContext) -> StepResult:
    # e.g., stdout from an external CLI probe
    return StepResult.from_json(Outcome.PASS, '{"target": "node-1", "score": 98}')

def verify(ctx: RunContext) -> StepResult:
    payload = ctx.read_json("probe")
    json_file = ctx.artifact_path("probe")  # <run directory>/probe.json when set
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
- **Run report.** Use `report.to_dict()`, `report.to_json()`, or `report.write_json(path)` for post-run integrations. Version 2 retains the version 1 outcome, execution order, and step data fields. A skipped step can include a `skip_reason` with a code and direct upstream step IDs. With `include_attempts=True` or CLI `--attempts`, the report includes `attempt_history`. When artifact persistence is configured it includes `artifact_dir`. Attempt records exclude step payloads. Concurrent branches can finish in different orders.

An exporter can read the same fields from Python or from saved JSON. For example, this formatter accepts both report versions.

```python
def format_skips(payload: dict) -> list[str]:
    lines = []
    for step_id in payload["execution_order"]:
        step = payload["steps"][step_id]
        if step["outcome"] == "skipped":
            reason = step.get("skip_reason", {})
            lines.append(f"{step_id}: {reason.get('code', step['summary'])}")
    return lines

for line in format_skips(report.to_dict()):
    print(line)
```

## 5. Compose and Run a Custom Suite

The runnable [JSON suite](../src/dag_harness/examples/json_suite.py) composes two instances of the same probe group. Each receives a target ID and a callable that returns JSON. The probe uses `StepResult.from_json()` and declares its output keys. Its validator declares the dependency and uses `ctx.read_json()`. The summary consumes the successful validation outputs and depends on both branches and the delivery gate.

Use the same factory from Python or the CLI. In your own package, export a zero-argument function returning a `GraphRunner` and substitute its import path for `dag_harness.examples.json_suite:build_runner`. Pass runtime configuration through the JSON object file accepted by `--params`. The example accepts `limit` and `publish`.

```python
from dag_harness.examples.json_suite import build_runner

report = build_runner().run(
    params={"limit": 50}, max_workers=2, context_scope="ancestors", include_attempts=True,
)
```

```sh
uv run dag-harness --factory dag_harness.examples.json_suite:build_runner \
  --workers 2 --context-scope ancestors --artifacts artifacts --graph-after --attempts
```

For a unit test of one probe group, build `GraphRunner(probe_steps("east", fake_probe))` and supply a fake returning `'{"target":"east","metrics":{"temperature":42}}'`. Verify the validator's result and payload without starting a real client.
