# Build Your Own Suite

## Define an importable factory

Install `dag-test-harness` in your project and make `my_suite.py` importable. The CLI calls `build_runner()` with no arguments.

```text
ctx.params["temperature"] --> probe -- JSON --> validate --> PASS or FAIL
                                                   ^
ctx.params["limit"] -------------------------------+
```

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
uv run dag-harness my_suite:build_runner --graph
uv run dag-harness my_suite:build_runner --graph-after
```

| Input | CLI or Python |
|---|---|
| JSON file containing `{"temperature":48,"limit":45}` | Add `--params path/to/params.json` to the run command |
| Python dictionary | `build_runner().run(params={"temperature": 48, "limit": 45})` |

Both inputs produce FAIL because 48 exceeds the limit of 45.

## Preview a larger suite with `--graph`

The [bundled JSON suite](../src/dag_harness/examples/json_suite.py) uses the same probe group twice. Run it directly from this repository.

```sh
uv run dag-harness dag_harness.examples.json_suite:build_runner --graph
```

The CLI samples below use ASCII branch markers.

```text
DAG (6 steps, 4 layers)
=======================
Layer 0 (roots) [parallel x2]
  +-- east_probe  (produces=target,metrics)
  |     feeds: east_validate
  `-- west_probe  (produces=target,metrics)
        feeds: west_validate
Layer 1 [parallel x2]
  +-- east_validate  (produces=temperature; consumes=east_probe.metrics)
  |     needs: east_probe | feeds: delivery, summary
  `-- west_validate  (produces=temperature; consumes=west_probe.metrics)
        needs: west_probe | feeds: delivery, summary
Layer 2
  `-- delivery  (gated; produces=iterations,converged,count)
        needs: east_validate, west_validate | feeds: summary
Layer 3
  `-- summary  (always_run)
        needs: east_validate, west_validate, delivery
```

| Graph label | Meaning |
|---|---|
| `needs` / `feeds` | Direct prerequisites / direct dependents |
| `produces` / `consumes` | Declared output keys / required ancestor keys |
| `parallel x2` | Two independent steps in this layer |

## Inspect the executed suite with `--graph-after`

```sh
uv run dag-harness dag_harness.examples.json_suite:build_runner \
  --workers 2 --artifacts artifacts --attempts --graph-after
```

Delivery recovers on the second iteration. Durations, run directories and the order of concurrent steps vary.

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
  +-- [PASS] east_probe (0.5ms)  (produces=target,metrics)
  |     feeds: east_validate
  `-- [PASS] west_probe (0.6ms)  (produces=target,metrics)
        feeds: west_validate
Layer 1 [parallel x2]
  +-- [PASS] east_validate (0.7ms)  (produces=temperature; consumes=east_probe.metrics)
  |     needs: east_probe | feeds: delivery, summary
  `-- [PASS] west_validate (0.7ms)  (produces=temperature; consumes=west_probe.metrics)
        needs: west_probe | feeds: delivery, summary
Layer 2
  `-- [INFO] delivery (0.3ms)  (gated; produces=iterations,converged,count)
        needs: east_validate, west_validate | feeds: summary
Layer 3
  `-- [PASS] summary (0.4ms)  (always_run)
        needs: east_validate, west_validate, delivery
```

### Follow a payload through the run

```text
east_probe.json --> east_validate.json --+
                                         +--> summary.json
west_probe.json --> west_validate.json --+
```

| File | Payload |
|---|---|
| `east_probe.json` | `{"target":"east","metrics":{"temperature":42}}` |
| `east_validate.json` | `{"temperature":42}` |
| `summary.json` | `{"temperatures":{"east":42,"west":48}}` |

Find these files in the directory printed on the `Artifacts` line. [Inter-step JSON and exports](extensibility.md#4-inter-step-json-payloads-and-exports)

### Inspect a gate skip

Set `{"publish": false}` in a parameters file and add `--params path/to/params.json` to the annotated run.

```text
  `-- [SKIPPED] delivery  (gated; produces=iterations,converged,count)
        needs: east_validate, west_validate | feeds: summary
        skip: gate_false
```

[CLI reference](cli.md) · [Extension guide](extensibility.md)
