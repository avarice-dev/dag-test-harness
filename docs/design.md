# Design Choices

`dag-test-harness` is a lightweight, Python-first DAG test runner built on the standard library (`graphlib`, `concurrent.futures`, `dataclasses`, `json`). Its core stays small by keeping execution semantics deterministic and pushing domain logic, integrations, and execution policies to user code.

For usage and API details, see [Build Your Own Suite](your-own-suite.md), [Extension Guide](extensibility.md), and [CLI Reference](cli.md).

## Architectural Principles

| Choice | Rationale | Trade-off |
|---|---|---|
| **Python library first, thin CLI** | Suites are authored, typed, and unit-tested as normal Python; the CLI only loads `MODULE:CALLABLE` and prints or serializes results. | No standalone non-Python workflow language. |
| **Zero runtime dependencies** | Runs anywhere Python and `uv` exist without version conflicts or transitive dependency churn. | Relies on stdlib primitives (`graphlib`, threads, `json`). |
| **Single execution model** | One scheduling and visibility contract across serial, parallel, and nested runs eliminates mode flags and subtle behavior drift. | Teardown/summary steps must explicitly list every branch they inspect in `needs`. |
| **User-owned extensibility** | Step callables, factories, and a single event callback handle custom integrations cleanly without framework plugins. | Users write small wrappers for domain-specific policies like backoff or subprocess timeouts. |

## Continuous Dependency-Driven Scheduling & Ancestor Visibility

With `max_workers > 1`, `GraphRunner` uses **continuous dependency-driven scheduling**: a single `ThreadPoolExecutor` keeps up to `max_workers` ready steps in flight and releases dependents via `wait(..., return_when=FIRST_COMPLETED)` as soon as their own prerequisites finish. With `max_workers=1`, ready nodes drain synchronously with no thread pool overhead.

```mermaid
flowchart LR
    A["fast_setup (1s)"] --> B["fast_check (1s)"]
    C["slow_setup (60s)"] --> D["slow_check (1s)"]
    B --> E["summary (always_run)"]
    D --> E
```

In this graph, `fast_check` starts at `t = 1s` without waiting for `slow_setup`. Because unrelated branches run concurrently, `RunContext` enforces **strict ancestor visibility** in all modes (serial, concurrent, and nested loops):

- A step's body, `when` gate, status helpers (`ctx.any_failed()`, `ctx.any_info()`), and `ctx.artifact_path()` see *only* declared transitive ancestors (`needs`, recursively).
- What a step can read depends solely on graph edges, never on wall-clock timing or worker count.
- `always_run=True` cleanup or summary steps declare `needs` on every branch they inspect, making teardown dependencies explicit in `--graph` output.

## Five-State Outcomes & Structured Skips

Test pipelines routinely need to distinguish a clean pass from a non-fatal anomaly (a fallback path taken, a healed retry, or an advisory threshold) and a test failure from a harness/code error.

- `INFO` surfaces in `overall_outcome` without blocking downstream steps.
- `FAIL` and `ERROR` block normal downstream steps transitively; `always_run=True` steps still execute for diagnostics or teardown.
- A step skipped because of an upstream failure continues to block its dependents. For a gate or callable skip, a direct dependent opts into skipping with `skip_on_upstream_skip=True`.
- Every skipped step carries a structured `SkipReason` (`upstream_blocked`, `upstream_skipped`, `gate_false`, or `step_skipped`), making skip causes machine-readable in `RunReport` and visible in `--graph-after`.

## Bounded Loops Inside an Acyclic Graph

`graphlib.TopologicalSorter` requires a strictly acyclic graph. Rather than weakening cycle validation, multi-step retry or convergence flows use `loop_step`, which wraps an inner `GraphRunner` inside a single outer `Step` with a mandatory `max_iterations` bound.

- The outer graph stays statically verifiable and renders cleanly as a layered DAG.
- Iteration state (`iteration`, `max_iterations`, `prev_report`) stays local to the loop, and the loop emits one structured `StepResult` (`iterations`, `converged`, `count`) to downstream steps.

## Single Event Stream (`on_event`) & Zero-Cost Instrumentation

Observability uses one optional callback, `on_event: EventHandler | None`, receiving frozen `RunEvent` records with `step_path` and `loop_iterations` uniformly across top-level and nested loop steps:

| Event `kind` | When emitted | Purpose |
|---|---|---|
| `step_started` | Once per step before gates and blocking checks | Live progress and step-entry hooks |
| `attempt_finished` | Once per actual callable invocation (after contract and serialization checks) | Per-attempt retry and loop diagnostics |
| `step_finished` | Once after final outcome and artifact publication (includes `result`) | Final status, metrics, and trace recording |

Key design properties:

- **One callback, user-composed fan-out:** Passing a single `on_event` keeps the runner API minimal; callers that want multiple subscribers compose them in a few lines of Python.
- **Independent persistence:** `trace_path` (`JsonlTraceObserver`) and `include_attempts=True` run alongside `on_event` without coupling user callbacks to trace formatting or report history.
- **Zero-cost when disabled:** When `on_event`, `trace_path`, and `include_attempts` are all unset, the runner skips event allocation, instrumentation locks, and per-attempt timers.
- **Predictable failure handling:** Callbacks run synchronously on the executing thread without holding internal locks around user code. If a subscriber raises, the runner records the first exception, disables further calls to that subscriber, lets scheduling and cleanup finish cleanly, and re-raises to the caller.

## Run-Scoped Atomic JSON Artifacts

When `artifact_dir` is provided, each run writes into a fresh child directory (`run-*`) using portable filenames and atomic temp-file replacement (`_artifacts.py`).

- Concurrent runs and repeated runs against the same parent directory never overwrite or expose stale artifacts from a previous run.
- Only a step's final serializable payload is published; serialization errors trigger configured retries, while filesystem publication errors fail the step without re-running the step callable.
- Downstream steps access upstream payloads through `ctx.read_json(step_id)` or `ctx.artifact_path(step_id)` without hard-coding filenames.

## Uniform CLI & Decoupled Examples

The CLI accepts a single required positional `MODULE:CALLABLE` factory plus `--params PATH` for JSON inputs. Reference suites under [`src/dag_harness/examples/`](../src/dag_harness/examples/__init__.py) are invoked through the exact same interface as user suites rather than through special-cased CLI flags or a built-in example registry.

- Keeps [`cli.py`](../src/dag_harness/cli.py) thin (~8 flags) and free of demo-only plumbing.
- Every example command in [Reference Examples](examples.md) doubles as a direct template for running your own suite.
- With `--json`, suite `stdout` is redirected to `stderr` so `stdout` always contains valid machine-readable report JSON.

## Explicit Non-Goals

Keeping the runner small requires saying no to features that belong in user code or dedicated orchestration systems:

| Out of scope | Why it stays out of core |
|---|---|
| **Declarative YAML/TOML DAG languages** | Leads to expression DSLs, variable interpolation, and schema bloat. Users who want config-driven suites can parse their own format into `list[Step]`. |
| **Plugin discovery and registration** | Standard Python imports and `MODULE:CALLABLE` factories are explicit and need no entry-point magic. |
| **Domain-specific execution primitives** | HTTP clients, SSH, hardware probes, and subprocess wrappers vary by project and belong in user step callables. |
| **Built-in step timeouts** | Python threads cannot be safely killed on timeout; thread-level timeouts either leak zombie threads or force `multiprocessing`/`asyncio` cancellation across the engine. |
| **Retry backoff, jitter, and exception filters** | Domain-specific retry policies are trivial to wrap around a step callable without expanding `Step` into a large config object. |
| **Caching, checkpoint-resume, and distributed workers** | Requires input hashing, durable state stores, and worker queues — better served by full workflow engines. |
