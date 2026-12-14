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
| **Parallel execution** | Pass `max_workers=N` to `runner.run(...)`. As each step finishes, the runner can release its dependents while work continues on other branches. |

Step bodies and gates see only their direct and transitive dependencies. This also applies to status helpers such as `ctx.any_failed()` and artifact access. Give cleanup or summary nodes dependencies on every branch they inspect. Each loop iteration has its own graph and results.

The runner uses continuous dependency-driven scheduling. With one worker it runs ready steps synchronously. With more workers it releases dependents as their prerequisites finish, up to the worker limit.

## 3. Observe Runs with RunEvent

Pass one callable as `on_event`. It receives events for the entire run, including nested loops. A callback can forward each event to multiple integrations.

```python
from dag_harness import RunEvent

def log_progress(event: RunEvent) -> None:
    if event.kind == "step_finished" and event.result is not None:
        print("/".join(event.step_path), event.loop_iterations, event.result.outcome.value)

report = runner.run(
    params={"endpoint": "worker-1"}, on_event=log_progress, include_attempts=True,
)
```

Every event includes `kind`, a `step_path` tuple ending with the step ID, and a `loop_iterations` tuple with a 1-based index per enclosing loop, outermost first. A top-level step has no enclosing loops, so its iteration tuple is empty.

| Event | When it fires | Additional fields |
|---|---|---|
| `step_started` | Once before upstream and gate checks | None |
| `attempt_finished` | After each invocation, including output validation | 1-based `attempt`, `outcome`, `summary`, individual `duration_ms` |
| `step_finished` | Once after retries and artifact publication | Final `outcome`, `summary`, `duration_ms` and full `result` |

Unused fields default to `None` except `summary`, which defaults to an empty string. `event.to_dict()` omits the result object, absent fields, and an empty start summary.

A blocked step, a false gate, or a gate exception produces a start and finish with zero attempts. A callable returning SKIPPED produces an attempt and defaults to the reason `step_skipped`. A successful attempt can still end in a step ERROR if publishing its artifact fails.

Callbacks run synchronously on the executing thread in lifecycle order for each step. Independent steps can invoke the callback concurrently. Synchronize shared state inside the callback. If a callback raises an ordinary exception, the runner disables it, continues tracing and cleanup, and raises the first exception after the run. Calls already in flight can finish.

Pass `trace_path=Path("run.jsonl")` to write one JSONL record per top-level finish. Each record contains `step_id`, `outcome`, `summary`, `data`, `attempts`, `duration_ms` and any `skip_reason`. Each run opens the file for writing. Concurrent records can appear in a different order from the scheduler's `execution_order`.

## 4. Inter-Step JSON Payloads and Exports

Steps can produce and consume structured JSON directly (in memory or persisted on disk for external CLI tools and post-mortem debugging):

- **Produce JSON from external tools or files**: `StepResult.from_json(Outcome.PASS, stdout_or_path, summary=...)` parses a JSON string or file path into `StepResult.data`.
- **Persist per-step JSON artifacts.** Pass a parent directory as `artifact_dir=Path("artifacts")` or `--artifacts`. Each run gets a unique child directory, available as `report.artifact_dir` and in CLI output. For normal IDs it contains `<step_id>.json`. Use `ctx.artifact_path(step_id)` for IDs that require filename encoding.
- **Publish final payloads.** Each non-skipped top-level step publishes its final serializable payload atomically. Serialization errors become `ERROR` and are eligible for configured retries. Publication errors become `ERROR` without calling the step again. Inner loops continue to expose their results in the loop report.
- **Consume upstream JSON**: downstream steps read `ctx.read_json("upstream_id")` (reads the current run's persisted JSON when available, or round-trips a completed step's data in memory) or pass `ctx.artifact_path("upstream_id")` directly to a subprocess.

See [Build Your Own Suite](your-own-suite.md#define-an-importable-factory) for runnable producer and consumer code.

Both the static graph topology and the final run report also serialize cleanly:

- **Terminal graph rendering**: `print(runner.render_graph())` prints the layered static DAG topology (with parallel frontier counts, gates, retries, and `produces`/`consumes` tags); `print(runner.render_graph(report))` overlays each step's `[PASS]`/`[INFO]`/`[FAIL]`/`[SKIPPED]`/`[ERROR]` outcome and duration.
- **Graph topology**: `runner.to_dict()` exports every step's `id`, `needs`, flags, `produces`, and `consumes` (useful for external visualizers, docs generation, or CI diffing).
- **Run report.** Use `report.to_dict()`, `report.to_json()`, or `report.write_json(path)` for post-run integrations. The report includes the overall outcome, execution order, and step results. Each skipped step includes a `skip_reason` with a code and direct upstream step IDs. With `include_attempts=True` or CLI `--attempts`, the report includes `attempt_history`. When artifact persistence is configured it includes `artifact_dir`. Attempt records exclude step payloads. Concurrent branches can finish in different orders.

An exporter can read the same fields from Python or from saved JSON.

```python
def format_skips(payload: dict) -> list[str]:
    lines = []
    for step_id in payload["execution_order"]:
        step = payload["steps"][step_id]
        if step["outcome"] == "skipped":
            lines.append(f"{step_id}: {step['skip_reason']['code']}")
    return lines

for line in format_skips(report.to_dict()):
    print(line)
```

## 5. Test a Step Group

To test a probe group from the [JSON suite](../src/dag_harness/examples/json_suite.py), build `GraphRunner(probe_steps("east", fake_probe))` and supply a fake returning `'{"target":"east","metrics":{"temperature":42}}'`. Verify the validator's result and payload without starting a real client.

## Non-Goals

- **Declarative suites and plugin discovery.** The harness accepts Python steps. Applications own YAML or TOML parsing, plugin discovery, and registration.
- **Execution policies.** Step functions and wrappers own timeouts, backoff, jitter, and subprocess handling. The runner bounds attempts and loop iterations.
- **Domain integrations.** Supply clients and operations such as HTTP requests, device access, and database queries through ordinary Python callables.
- **Persistence and distribution.** A run executes in one process with in-memory state. Artifact and report exports support inspection. Caching, checkpoint recovery, and distributed execution are outside the harness.
