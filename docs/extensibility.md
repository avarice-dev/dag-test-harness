# Extending dag-test-harness

Import the public API from `dag_harness`. The Python snippets below build on each other.

## 1. Define Steps and Data Contracts

```text
ctx.params["endpoint"] --> fetch_target -- endpoint --> run_probe
                                |
                                +-- also produces version
```

| Check | Rule | Failure |
|---|---|---|
| Graph construction | Each `consumes` source must be an ancestor | `GraphError` |
| Graph construction | If the source declares `produces`, the requested key must appear there | `GraphError` |
| Each PASS or INFO attempt | Result data must contain every declared output key | ERROR, eligible for retry |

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
| **Exclusive branch** | Two steps with the same `needs` and mutually exclusive `when` predicates. Rejoin at a downstream step listing both in `needs`. |
| **Skip cascade** | Put `when` on a gate step, then set `skip_on_upstream_skip=True` on every step in the gated chain. |
| **Always-run cleanup / diagnostics** | Set `always_run=True` (optionally combined with `when=lambda ctx: ctx.any_failed() or ctx.any_info()`). |
| **Flaky single step** | Set `max_attempts=N` to retry FAIL or ERROR up to N total calls. |
| **Multi-step retry / remediation loop** | Wrap an inner `list[Step]` in `loop_step(id=..., body=..., max_iterations=N, until=...)`. Each iteration receives `iteration`, `max_iterations`, and `prev_report` in `ctx.params`. |
| **Parallel execution** | Pass `max_workers=N` to `runner.run(...)`. As each step finishes, the runner can release its dependents while work continues on other branches. |

Steps and gates can inspect only their ancestors. Declare every branch that a cleanup or summary step needs. [Scheduling and visibility](design.md#ancestor-visibility)

## 3. Observe Runs with RunEvent

Pass one callback to `on_event`. It can forward events to multiple integrations.

```python
from dag_harness import RunEvent

def log_progress(event: RunEvent) -> None:
    if event.kind == "step_finished" and event.result is not None:
        print("/".join(event.step_path), event.loop_iterations, event.result.outcome.value)

report = runner.run(
    params={"endpoint": "worker-1"}, on_event=log_progress, include_attempts=True,
)
```

| Step location | `step_path` | `loop_iterations` |
|---|---|---|
| Top-level probe | `("probe",)` | `()` |
| Verify in delivery iteration 2 | `("delivery", "verify")` | `(2,)` |
| Gate in nested loops | `("outer", "inner", "gate")` | `(1, 3)` |

| Event | When it fires | Additional fields |
|---|---|---|
| `step_started` | Once before upstream and gate checks | None |
| `attempt_finished` | After each invocation, including output validation | 1-based `attempt`, `outcome`, `summary`, individual `duration_ms` |
| `step_finished` | Once after retries and artifact publication | Final `outcome`, `summary`, `duration_ms` and full `result` |

Unused fields default to `None` except `summary`, which defaults to an empty string. `event.to_dict()` omits the result object, absent fields, and an empty start summary.

| Case | Attempt events | Final outcome |
|---|---|---|
| Blocked or false gate | 0 | SKIPPED |
| Gate raises | 0 | ERROR |
| Callable returns SKIPPED on first call | 1 | SKIPPED, default reason `step_skipped` |
| First call fails, second succeeds | 2 | PASS |
| First call succeeds, artifact publication fails | 1 | ERROR |

Each step emits events in lifecycle order on its executing thread. Independent steps can call the handler concurrently, so synchronize shared state. If a callback raises, the runner disables it, lets in-flight calls, tracing and cleanup finish, then raises the first exception.

## 4. Inter-Step JSON Payloads and Exports

```text
JSON string or Path
        |
        v
StepResult.from_json(...) --> StepResult.data
                                   |
                    +--------------+----------------+
                    v                               v
           In-memory JSON round trip        Per-run artifact file
                    |                               |
                    +------------+------------------+
                                 v
                      ctx.read_json(step_id)
```

| Task | API or behavior |
|---|---|
| Enable artifacts | Pass `artifact_dir=Path("artifacts")` or `--artifacts artifacts` |
| Locate this run | Read `report.artifact_dir` or the CLI's artifacts line |
| Locate an upstream file | Use `ctx.artifact_path(step_id)` to account for encoded filenames |
| Read upstream JSON | `ctx.read_json(step_id)` uses the current run's file when available and otherwise round-trips result data |
| Publish a payload | Each non-skipped top-level step atomically writes its final serializable data. Loop results include the inner reports |
| Serialization fails | The attempt returns ERROR and can retry |
| File publication fails | The step ends in ERROR after its final attempt |

[Runnable producer and consumer](your-own-suite.md#define-an-importable-factory) · [Artifact isolation](design.md#artifact-isolation)

### Choose an output

| Output | Python | Contents |
|---|---|---|
| Static graph | `runner.render_graph()` | Layers, dependencies, gates, retries and contracts |
| Annotated graph | `runner.render_graph(report)` | Outcomes, durations and skip causes |
| Topology | `runner.to_dict()` | Step IDs, dependencies, flags and contracts |
| Live trace | `runner.run(trace_path=Path("run.jsonl"))` | One JSONL record per top-level finish |
| Run report | `report.to_dict()`, `report.to_json()`, `report.write_json(path)` | Overall outcome, execution order and step results |
| Attempt history | `runner.run(include_attempts=True)` | Adds `attempt_history` to the report, including nested attempts |

Each trace record contains `step_id`, `outcome`, `summary`, `data`, `attempts`, `duration_ms` and any `skip_reason`. Each run opens the trace file for writing. Concurrent finishes can appear in a different order from `report.execution_order`.

### Extract skip reasons from a report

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

```python
from dag_harness.examples.json_suite import probe_steps

def fake_probe(target: str) -> str:
    return '{"target":"east","metrics":{"temperature":42}}'

group = GraphRunner(probe_steps("east", fake_probe))
result = group.run().results["east_validate"]
assert result.outcome == Outcome.PASS
assert result.data["temperature"] == 42
```

## Non-Goals

| Runner responsibility | Application or external tooling |
|---|---|
| Python factories and steps | YAML or TOML parsing, plugin discovery and registration |
| Attempt limits and bounded loops | Timeouts, retry backoff, jitter and exception filters |
| Calling step functions | HTTP, SSH, device access, database queries and subprocess management |
| In-memory scheduling in one process | Distributed workers and job queues |
| JSON exports and artifacts | Caching, checkpointing and recovery |
