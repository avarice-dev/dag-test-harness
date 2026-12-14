# Design Choices

`dag-test-harness` stays small by enforcing one deterministic execution model and leaving domain clients, integrations, and execution policies to user code.

```text
Python suite ---> MODULE:CALLABLE ---> GraphRunner ---> RunReport
                                            |
                                            +---> on_event / JSONL trace / artifacts
```

| Choice | Benefit | Trade-off |
|---|---|---|
| **Python factories** | The CLI and library execute the exact same suites | Factories must be importable |
| **Standard library only** | Zero external runtime dependencies | Local execution with Python threads |
| **Single dependency model** | Identical inputs visible at every worker count | Every step must declare all dependencies it reads |
| **User-defined steps** | Domain logic stays in ordinary Python | Suites own their clients and execution policies |

## Continuous Dependency-Driven Scheduling

With `max_workers > 1`, the runner uses one `ThreadPoolExecutor` per graph and releases dependents via `wait(..., return_when=FIRST_COMPLETED)` as soon as their own prerequisites finish. With `max_workers=1`, ready nodes drain synchronously with no thread pool overhead.

```text
fast_setup (1s)  ---> fast_check (1s)  --\
                                          +--> summary (always_run)
slow_setup (60s) ---> slow_check (1s)  --/
```

With two workers, `fast_check` starts at `t = 1s` without waiting 59 seconds for `slow_setup`:

| Time | Worker 1 | Worker 2 |
|---|---|---|
| `0-1 s` | `fast_setup` | `slow_setup` |
| `1-2 s` | `fast_check` | `slow_setup` |
| `2-60 s` | Idle | `slow_setup` |
| `60-61 s` | Idle | `slow_check` |
| `61 s` | `summary` starts | Idle |

## Ancestor Visibility

Because unrelated branches finish concurrently, graph edges strictly define which results a step can read through `RunContext`. This rule applies uniformly to step bodies, `when` gates, status helpers (`ctx.any_failed()`, `ctx.any_info()`), and `ctx.artifact_path()` across serial, parallel, and nested runs.

| Step | Visible results |
|---|---|
| `fast_setup` or `slow_setup` | None |
| `fast_check` | `fast_setup` |
| `slow_check` | `slow_setup` |
| `summary` | Both checks and both setups |

## Failure and Skip Propagation

Hard failures block downstream work transitively while optional gates isolate skips to steps that opt in:

```text
validate [FAIL] ---> publish [SKIPPED] ---> announce [SKIPPED]
                       \
                        +--> cleanup [runs: always_run=True]
```

| `SkipReason` code | Cause | Effect on ordinary dependents |
|---|---|---|
| `upstream_blocked` | An upstream `FAIL` or `ERROR` | Blocking propagates transitively through the branch |
| `gate_false` | `when(ctx)` returned `False` | Only direct dependents with `skip_on_upstream_skip=True` skip |
| `step_skipped` | The step callable returned `SKIPPED` | Same as `gate_false` |
| `upstream_skipped` | A direct dependency skipped and this step opted in | Each subsequent step must opt in |

`always_run=True` bypasses upstream blocking and skip checks, while the step's own `when` gate still applies. See [Outcomes and Data Flow](../README.md#outcomes-and-data-flow).

## Bounded Loops

`graphlib.TopologicalSorter` requires an acyclic graph. `loop_step` supports multi-step retry or convergence flows by wrapping a bounded inner `GraphRunner` inside one outer `Step`:

```text
Outer DAG:   setup ---> [ loop_step (<= max_iterations) ] ---> certify
                                |
                                v
Inner DAG:                apply ---> verify ---> remediate
```

| Boundary | Data |
|---|---|
| Into each inner run | Outer params plus `iteration`, `max_iterations`, and `prev_report` |
| Stop condition | `until(report)` returns `True` or `max_iterations` is reached |
| Back to the outer graph | One `StepResult` with `iterations`, `converged`, and `count` |

Both outer and inner graphs remain statically acyclic and validated before execution.

## Event Routing

Observability flows through a single `RunEvent` stream rather than separate top-level and retry hook APIs:

```text
                   +--> on_event          (all lifecycle events)
steps ---> RunEvent +--> attempt_history  (completed attempts)
                   +--> JSONL trace       (top-level finishes)
```

When `on_event`, `trace_path`, and `include_attempts` are all disabled, the runner skips event allocation, instrumentation locks, and per-attempt timers. See [Observe Runs with RunEvent](extensibility.md#3-observe-runs-with-runevent).

## Artifact Isolation

Each run with `artifact_dir` writes into a fresh `run-*` child directory and publishes payloads atomically via temp-file replacement:

```text
artifacts/
  run-<id-1>/            # first run
    probe.json
    validate.json
  run-<id-2>/            # second run (probe skipped -> no probe.json)
    summary.json
```

Repeated or concurrent runs never overwrite each other, and a skipped producer leaves no stale file behind. See [Inter-Step JSON Payloads and Exports](extensibility.md#4-inter-step-json-payloads-and-exports).

## Scope

See [Non-Goals](extensibility.md#non-goals) for the explicit boundary between runner responsibilities and user code.
