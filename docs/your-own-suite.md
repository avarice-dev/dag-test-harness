# Build Your Own Suite

Write suites as normal Python modules that expose a zero-argument factory returning a `GraphRunner`. Both your Python code and the `dag-harness` CLI run the exact same factory.

## Define an Importable Factory

Install `dag-test-harness` in your project and create an importable module such as `my_suite.py`:

```text
params["temperature"] ---> probe --(JSON)--> validate ---> PASS / FAIL
                                                ^
params["limit"] --------------------------------+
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

With `my_suite` on your Python import path, preview the topology or run it with an outcome-annotated graph:

```bash
uv run dag-harness my_suite:build_runner --graph
uv run dag-harness my_suite:build_runner --graph-after
```

Pass per-run inputs through `--params` on the CLI or `params=` in Python:

| Input | CLI or Python |
|---|---|
| JSON file containing `{"temperature":48,"limit":45}` | Add `--params path/to/params.json` to the CLI command |
| Python dictionary | `build_runner().run(params={"temperature": 48, "limit": 45})` |

Both produce `FAIL` because `48` exceeds the limit of `45`.

## Preview a Larger Suite with `--graph`

The [bundled JSON suite](../src/dag_harness/examples/json_suite.py) composes two probe/validate branches, a gated delivery loop, and an always-run summary. Preview its static topology without executing any steps:

```bash
uv run dag-harness dag_harness.examples.json_suite:build_runner --graph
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

| Graph label | Meaning |
|---|---|
| `needs` / `feeds` | Direct prerequisites / direct dependents |
| `produces` / `consumes` | Declared output keys / required ancestor keys |
| `parallel x2` | Two independent steps in this layer |

## Inspect the Executed Suite with `--graph-after`

Run the same suite with parallel workers, persisted JSON artifacts, and attempt diagnostics:

```bash
uv run dag-harness dag_harness.examples.json_suite:build_runner \
  --workers 2 --artifacts artifacts --attempts --graph-after
```

`delivery` fails on its first loop iteration and recovers on the second, producing overall `INFO`. Durations, run directory names, and concurrent completion order vary across runs.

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

### Follow a Payload Through the Run

Each non-skipped top-level step writes its JSON payload into the run directory printed on the `Artifacts:` line:

```text
east_probe.json ---> east_validate.json --\
                                           +--> summary.json
west_probe.json ---> west_validate.json --/
```

| File | Payload |
|---|---|
| `east_probe.json` | `{"target":"east","metrics":{"temperature":42}}` |
| `east_validate.json` | `{"temperature":42}` |
| `summary.json` | `{"temperatures":{"east":42,"west":48}}` |

See [Inter-Step JSON Payloads and Exports](extensibility.md#4-inter-step-json-payloads-and-exports) for artifact and report details.

### Inspect a Gate Skip

Put `{"publish": false}` in a JSON file and pass `--params path/to/params.json` to see structured skip causes in `--graph-after`:

```text
  └── [SKIPPED] delivery  (gated; produces=iterations,converged,count)
        needs: east_validate, west_validate | feeds: summary
        skip: gate_false
```

See [CLI Reference](cli.md) for all flags or [Extension Guide](extensibility.md) for contracts, events, and control flow.
