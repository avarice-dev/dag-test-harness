# Extending dag-test-harness

The core engine ([`models.py`](../src/dag_harness/models.py) and [`runner.py`](../src/dag_harness/runner.py)) is domain-agnostic. Your own suite imports only from `dag_harness` and wires domain clients, assertions, and integrations directly in Python.

## 1. Define Steps and Data Contracts

Declare `produces` and `consumes` on `Step` to turn implicit dictionary lookups into checked contracts.

```text
params["endpoint"] ---> fetch_target ---(endpoint, version)---> run_probe
```

| Check timing | Rule | On violation |
|---|---|---|
| Graph construction | Every `consumes` source must be a declared ancestor | Raises `GraphError` |
| Graph construction | If the source declares `produces`, the consumed key must be listed there | Raises `GraphError` |
| Each `PASS` / `INFO` attempt | Returned `data` must contain every key in `produces` | Converts to `ERROR` (eligible for retry) |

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

Compose branches, skip cascades, teardown steps, retries, and bounded loops from `Step` flags and `loop_step`:

| Pattern | How to wire it |
|---|---|
| **Exclusive branch** | Give two steps the same `needs` and mutually exclusive `when` predicates; rejoin downstream by listing both in `needs`. |
| **Skip cascade** | Put `when` on a gate step, then set `skip_on_upstream_skip=True` on every step in the gated chain. |
| **Always-run cleanup / diagnostics** | Set `always_run=True`, optionally combined with `when=lambda ctx: ctx.any_failed() or ctx.any_info()`. |
| **Flaky single step** | Set `max_attempts=N` to retry `FAIL` or `ERROR` up to `N` total calls. |
| **Multi-step retry / remediation loop** | Wrap an inner `list[Step]` in `loop_step(id=..., body=..., max_iterations=N, until=...)`. Each iteration receives `iteration`, `max_iterations`, and `prev_report` in `ctx.params`. |
| **Parallel execution** | Pass `max_workers=N` to `runner.run(...)`. Dependents start as soon as their own prerequisites finish. |

Steps and gates can inspect *only* their declared ancestors, so list every branch a cleanup or summary step needs. See [Ancestor visibility](design.md#ancestor-visibility).

## 3. Observe Runs with RunEvent

Pass a single `on_event` callback to observe top-level steps, retries, and nested loop steps through one interface. Callers that need multiple subscribers compose them in Python.

```python
from dag_harness import GraphRunner, Outcome, RunEvent, Step, StepResult

def log_progress(event: RunEvent) -> None:
    if event.kind == "step_finished" and event.result is not None:
        print("/".join(event.step_path), event.loop_iterations, event.result.outcome.value)

runner = GraphRunner([Step("probe", lambda ctx: StepResult(Outcome.PASS, "ok"))])
report = runner.run(on_event=log_progress, include_attempts=True)
```

Every `RunEvent` carries `step_path` (enclosing loop IDs followed by step ID) and `loop_iterations` (1-based iteration indices from outermost to innermost):

| Step location | `step_path` | `loop_iterations` |
|---|---|---|
| Top-level `probe` | `("probe",)` | `()` |
| `verify` in `delivery` iteration 2 | `("delivery", "verify")` | `(2,)` |
| `gate` in nested loops | `("outer", "inner", "gate")` | `(1, 3)` |

| Event `kind` | When it fires | Additional fields |
|---|---|---|
| `step_started` | Once per step, before upstream and gate checks | None |
| `attempt_finished` | After each callable invocation, including contract and JSON checks | 1-based `attempt`, `outcome`, `summary`, individual `duration_ms` |
| `step_finished` | Once after final outcome and artifact publication | Final `outcome`, `summary`, `duration_ms`, full `result` |

Unused fields default to `None` except `summary` (`""`). `event.to_dict()` omits `result`, absent fields, and an empty `step_started` summary.

| Execution case | `attempt_finished` count | Final outcome |
|---|---|---|
| Blocked upstream or `when` returned `False` | `0` | `SKIPPED` |
| `when` gate raised an exception | `0` | `ERROR` |
| Callable returned `SKIPPED` | `1` | `SKIPPED` (defaults to `SkipReason("step_skipped")`) |
| First attempt failed, second passed | `2` | `PASS` |
| Callable passed, artifact publication failed | `1` | `ERROR` |

Events fire synchronously on the executing thread in per-step lifecycle order. With `max_workers > 1`, independent steps can invoke `on_event` concurrently, so synchronize shared state. If `on_event` raises, the runner disables further calls to it, lets in-flight calls, tracing, and cleanup finish, then re-raises the first exception.

## 4. Inter-Step JSON Payloads and Exports

Steps can exchange structured JSON in memory or persist run-scoped files on disk for external CLI tools and post-mortem debugging.

```text
JSON string / Path
       |
       v
StepResult.from_json() ---> StepResult.data
                             /           \
               in-memory round-trip     run-scoped artifact file
                             \           /
                         ctx.read_json(step_id)
```

| Task | API or behavior |
|---|---|
| Enable artifacts | Pass `artifact_dir=Path("artifacts")` or `--artifacts artifacts` |
| Locate this run | Read `report.artifact_dir` or the CLI `Artifacts:` line |
| Locate an upstream file | Call `ctx.artifact_path(step_id)` (handles encoded filenames safely) |
| Read upstream JSON | Call `ctx.read_json(step_id)` (reads the current run's file when persisted, else round-trips in memory) |
| Publish payloads | Non-skipped top-level steps atomically write their final serializable payload; loop results include inner reports |
| Serialization failure | Converts the attempt to `ERROR` and remains eligible for retries |
| Publication failure | Ends the step in `ERROR` after the final attempt without re-invoking the callable |

See [Build Your Own Suite](your-own-suite.md#define-an-importable-factory) for runnable producer/consumer code and [Artifact isolation](design.md#artifact-isolation) for the directory layout.

### Choose an Output

| Output | Python API | Contents |
|---|---|---|
| Static graph | `runner.render_graph()` | Layers, dependencies, gates, retries, and contracts |
| Annotated graph | `runner.render_graph(report)` | Outcomes, durations, and skip reasons |
| Topology dict | `runner.to_dict()` | Step IDs, dependencies, flags, and contracts |
| Live JSONL trace | `runner.run(trace_path=Path("run.jsonl"))` | One JSONL record per completed top-level step |
| Run report | `report.to_dict()`, `report.to_json()`, `report.write_json(path)` | Overall outcome, execution order, and step results |
| Attempt history | `runner.run(include_attempts=True)` | Adds `attempt_history` to the report (including nested loop attempts) |

Each JSONL trace record contains `step_id`, `outcome`, `summary`, `data`, `attempts`, `duration_ms`, and any `skip_reason`. Each run opens the trace file fresh; concurrent finishes can appear in a different order than `report.execution_order`.

### Extract Skip Reasons from a Report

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

## 5. Unit-Test a Step Group

Because suites are plain Python, you can test reusable step groups in isolation with fakes:

```python
from dag_harness import GraphRunner, Outcome
from dag_harness.examples.json_suite import probe_steps

def fake_probe(target: str) -> str:
    return '{"target":"east","metrics":{"temperature":42}}'

group = GraphRunner(probe_steps("east", fake_probe))
result = group.run().results["east_validate"]
assert result.outcome == Outcome.PASS
assert result.data["temperature"] == 42
```

## Non-Goals

Core scope is intentionally frozen so the runner stays lightweight and predictable:

| Runner responsibility | Application or external tooling |
|---|---|
| Python factories and steps | Declarative YAML/TOML DAG languages, plugin discovery, and registration |
| Attempt limits and bounded loops | Timeouts, retry backoff, jitter, and exception filters |
| Calling step functions | HTTP, SSH, device access, database queries, and subprocess wrappers |
| In-memory scheduling in one process | Distributed workers and job queues |
| JSON exports and run-scoped artifacts | Caching, checkpoint-resume, and durable state machines |
