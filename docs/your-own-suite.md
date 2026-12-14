# Build Your Own Suite

## Define an importable factory

In a project that has `dag-test-harness` installed, create an importable module such as `my_suite.py`. Its zero-argument factory should return a `GraphRunner`. Put per-run inputs in `ctx.params` and have each step declare the upstream results it uses.

```python
import json

from dag_harness import GraphRunner, Outcome, RunContext, Step, StepResult


def probe(ctx: RunContext) -> StepResult:
    raw = json.dumps({"temperature": ctx.params.get("temperature", 42)})
    return StepResult.from_json(Outcome.PASS, raw)


def validate(ctx: RunContext) -> StepResult:
    temperature = ctx.read_json("probe")["temperature"]
    limit = ctx.params.get("limit", 50)
    outcome = Outcome.PASS if temperature <= limit else Outcome.FAIL
    return StepResult(outcome, f"Temperature {temperature}, limit {limit}")


def build_runner() -> GraphRunner:
    return GraphRunner([
        Step("probe", probe, produces=("temperature",)),
        Step("validate", validate, needs=("probe",), consumes=(("probe", "temperature"),)),
    ])
```

With `my_suite` on the project's import path, preview the topology or run it with an annotated graph.

```sh
uv run dag-harness --factory my_suite:build_runner --graph
uv run dag-harness --factory my_suite:build_runner --graph-after
```

To pass parameters, put a JSON object such as `{"temperature": 48, "limit": 45}` in a file and add `--params path/to/params.json` to the run command. From Python, call `build_runner().run(params={"temperature": 48, "limit": 45})`.

## Preview a larger suite with `--graph`

The runnable [JSON suite](../src/dag_harness/examples/json_suite.py) composes two probe groups with distinct step IDs, each using an injected JSON-producing callable. Its validators consume the probe JSON, a bounded delivery loop depends on both validators, and an always-run summary collects available readings. Use its factory to try both graph modes without creating a module.

```sh
uv run dag-harness --factory dag_harness.examples.json_suite:build_runner --graph
```

```text
DAG (6 steps, 4 layers)
=======================
Layer 0 (roots) [parallel x2]
  ├── east_probe  (produces=target,metrics)
  │     feeds: east_validate
  └── west_probe  (produces=target,metrics)
        feeds: west_validate
Layer 1 [parallel x2]
  ├── east_validate  (produces=temperature; consumes=east_probe.metrics)
  │     needs: east_probe | feeds: delivery, summary
  └── west_validate  (produces=temperature; consumes=west_probe.metrics)
        needs: west_probe | feeds: delivery, summary
Layer 2
  └── delivery  (gated; produces=iterations,converged,count)
        needs: east_validate, west_validate | feeds: summary
Layer 3
  └── summary  (always_run)
        needs: east_validate, west_validate, delivery
```

`--graph` calls the factory to build the runner and exits before executing any step. Read each step's `needs` and `feeds` lines to trace its dependencies and dependents.

## Inspect the executed suite with `--graph-after`

```sh
uv run dag-harness --factory dag_harness.examples.json_suite:build_runner \
  --workers 2 --context-scope ancestors --artifacts artifacts --attempts --graph-after
```

`--graph-after` prints the execution summary and then overlays final outcomes and durations on the topology. The delivery loop recovers on the second iteration and finishes with INFO. Run directory names, durations, and the order of concurrent steps in the summary vary.

```text
Factory: dag_harness.examples.json_suite:build_runner | Overall: INFO
Artifacts: artifacts/run-example
----------------------------------------------------------------------------------
  east_probe             PASS     Read east metrics
  west_probe             PASS     Read west metrics
  east_validate          PASS     east temperature 42, limit 50
  west_validate          PASS     west temperature 48, limit 50
  delivery               INFO     Converged in 2/2 iteration(s)
    delivery/verify (loop 1) attempt 1: FAIL (0.0ms) Simulated delivery is still pending
    delivery/verify (loop 2) attempt 1: PASS (0.0ms) Delivery confirmed
  summary                PASS     Collected available readings
----------------------------------------------------------------------------------
DAG (6 steps, 4 layers) | overall: INFO
=======================================
Layer 0 (roots) [parallel x2]
  ├── [PASS] east_probe (0.5ms)  (produces=target,metrics)
  │     feeds: east_validate
  └── [PASS] west_probe (0.6ms)  (produces=target,metrics)
        feeds: west_validate
Layer 1 [parallel x2]
  ├── [PASS] east_validate (0.7ms)  (produces=temperature; consumes=east_probe.metrics)
  │     needs: east_probe | feeds: delivery, summary
  └── [PASS] west_validate (0.7ms)  (produces=temperature; consumes=west_probe.metrics)
        needs: west_probe | feeds: delivery, summary
Layer 2
  └── [INFO] delivery (0.3ms)  (gated; produces=iterations,converged,count)
        needs: east_validate, west_validate | feeds: summary
Layer 3
  └── [PASS] summary (0.4ms)  (always_run)
        needs: east_validate, west_validate, delivery
```

The directory named on the `Artifacts` line contains the probe payloads that the validators read. For example, `east_probe.json` contains `{"target": "east", "metrics": {"temperature": 42}}`. See [inter-step JSON and exports](extensibility.md#4-inter-step-json-payloads-and-exports) for artifact and report behavior.

Set `{"publish": false}` in a parameters file and run the same factory with `--params path/to/params.json --graph-after` to inspect a gate skip. The graph includes the structured skip reason alongside the dependency lines.

```text
  └── [SKIPPED] delivery  (gated; produces=iterations,converged,count)
        needs: east_validate, west_validate | feeds: summary
        skip: gate_false
```

Use the [CLI reference](cli.md) for output options, or the [extension guide](extensibility.md) for data contracts, observers, and custom control flow.
