# Design Choices

```text
Python code ------------------+
                              v
CLI --> MODULE:CALLABLE --> GraphRunner --> RunReport
                              |
                              +--> optional events, trace and artifacts
```

| Choice | Benefit | Trade-off |
|---|---|---|
| Python factories | The CLI and library run the same suites | The factory must be importable |
| Standard library | Zero external runtime dependencies | Local execution with Python threads |
| One dependency graph | The same inputs are visible at every worker count | Each step must declare its dependencies |
| User-defined steps | Domain logic stays in ordinary Python | Suites own their clients and execution policies |

## Continuous dependency-driven scheduling

```text
fast_setup (1s)  --> fast_check (1s) --+
                                       +--> summary (always_run)
slow_setup (60s) --> slow_check (1s) --+
```

With two workers, `fast_check` can start 59 seconds before `slow_setup` finishes.

| Time | Worker 1 | Worker 2 |
|---|---|---|
| 0-1 s | `fast_setup` | `slow_setup` |
| 1-2 s | `fast_check` | `slow_setup` |
| 2-60 s | Available | `slow_setup` |
| 60-61 s | Available | `slow_check` |
| 61 s | `summary` starts | Available |

One worker runs ready steps synchronously. With multiple workers, the coordinator uses a single thread pool per graph and `wait(..., return_when=FIRST_COMPLETED)` to release newly ready steps.

## Ancestor visibility

Graph edges determine which results a step can read through `RunContext`. The rule covers gates, status helpers and artifact lookups, including inside loops.

| Step | Visible results |
|---|---|
| `fast_setup` or `slow_setup` | None |
| `fast_check` | `fast_setup` |
| `slow_check` | `slow_setup` |
| `summary` | Both checks and both setups |

## Failure and skip propagation

```text
validate [FAIL] --> publish [SKIPPED] --> announce [SKIPPED]
                       |
                       +--> cleanup [runs with always_run=True]
```

| Skip reason | Cause | Effect on ordinary dependents |
|---|---|---|
| `upstream_blocked` | An upstream failure or error | Blocking continues through the branch |
| `gate_false` | The gate returned false | Only direct dependents with `skip_on_upstream_skip=True` skip |
| `step_skipped` | The callable returned SKIPPED | Same as a false gate |
| `upstream_skipped` | A direct dependency skipped and this step opted in | Each subsequent step must opt in |

`always_run=True` bypasses upstream blocking and skip checks. The step's own `when` gate still applies. See [outcome precedence](../README.md#outcomes-and-data-flow).

## Bounded loops

```text
Outer graph     setup --> loop_step --> certify
                              |
                              +-- runs an inner DAG up to max_iterations
                                  apply --> verify --> remediate
```

| Boundary | Data |
|---|---|
| Into each inner run | Outer parameters plus `iteration`, `max_iterations` and `prev_report` |
| Stop condition | `until(report)` succeeds or the iteration limit is reached |
| Back to the outer graph | A single result with `iterations`, `converged` and `count` |

Each graph stays acyclic, so `graphlib.TopologicalSorter` can validate both before execution.

## Event routing

```text
Top-level and nested steps
            |
            v
         RunEvent --+--> on_event          all lifecycle events
                    +--> attempt_history   completed attempts
                    +--> JSONL trace       top-level finishes
```

With all three options off, the runner skips event allocation, instrumentation locks and per-attempt timers. See [event fields and callback behavior](extensibility.md#3-observe-runs-with-runevent).

## Artifact isolation

```text
artifacts/
+-- run-a/                  First run
|   +-- probe.json
|   +-- validate.json
+-- run-b/                  Second run, probe skipped
    +-- summary.json
```

Each run gets a fresh directory. The runner writes a temporary file beside its destination and atomically replaces the destination once the final payload is ready. A skipped producer leaves no file for that run. See [JSON handling and publication errors](extensibility.md#4-inter-step-json-payloads-and-exports).

## Scope

The [extension guide](extensibility.md#non-goals) lists the responsibilities of the runner and suite authors.
