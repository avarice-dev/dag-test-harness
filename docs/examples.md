# Reference Examples

Four distinct DAG topologies are bundled under [`src/dag_harness/examples/`](../src/dag_harness/examples/__init__.py) to demonstrate different control-flow patterns on the same `GraphRunner`.

| Example | Topology | Source |
|---|---|---|
| `device` | Exclusive branch (`upgrade` XOR `downgrade`) + rejoin + diagnostics/teardown | [device_validation.py](../src/dag_harness/examples/device_validation.py) |
| `release` | 4-way parallel fan-out + approval gate + skip-propagation cascade | [release_pipeline.py](../src/dag_harness/examples/release_pipeline.py) |
| `data` | 3 independent parallel roots + multi-way join + `publish` vs. `quarantine` fork | [data_pipeline.py](../src/dag_harness/examples/data_pipeline.py) |
| `convergence` | Bounded multi-step loop (`apply` → `verify` → `remediate`, max 3 iterations) | [convergence_loop.py](../src/dag_harness/examples/convergence_loop.py) |

## Example DAG Shapes

### 1. `device` — Exclusive Branch and Rejoin

```text
probe_device
 ├──> upgrade_os   (when os_action == "upgrade", max_attempts=2)
 └──> downgrade_os (when os_action == "downgrade", max_attempts=2, may return INFO)
        └──> verify_os_ready (max_attempts=2)
               └──> deploy_software
                      ├──> check_functional
                      └──> check_telemetry (may return INFO)
                             └──> collect_diagnostics (always_run, when fail or info)
                                    └──> teardown_device (always_run)
```

### 2. `release` — Wide Fan-Out, Gate, and Skip Cascade

```text
prepare
 ├──> lint
 ├──> unit_tests
 ├──> integration_tests
 └──> security_scan (may return INFO advisory)
        └──> approval_gate (when approved=True)
               └──> deploy_canary (skip_on_upstream_skip)
                      └──> canary_soak (skip_on_upstream_skip, max_attempts=2)
                             └──> promote_prod (skip_on_upstream_skip)
                                    └──> notify (always_run)
```

### 3. `data` — Independent Parallel Roots and Quarantine Fork

```text
fetch_orders    ──> validate_orders ──┐
fetch_users     ──> validate_users  ──┼──> join_and_enrich (may return INFO drift)
fetch_inventory ──────────────────────┘      ├──> publish_warehouse
                                             └──> quarantine_batch (always_run, when any_failed)
                                                    └──> cleanup_staging (always_run)
```

### 4. `convergence` — Bounded Multi-Step Loop (`loop_step`)

```text
seed_environment
 └──> converge_loop (max_iterations=3; INFO if healed on retry, FAIL if exhausted)
        │   ┌─ inner DAG per iteration ──────────────────────────────┐
        │   │ apply_state ─> run_verification ─> remediate (on fail) │
        │   └────────────────────────────────────────────────────────┘
        └──> certify_result
               └──> archive_report (always_run)
```

## Run the examples

Each factory accepts parameters through the runner. The following shell commands write small JSON files in the current directory.

### Branch on the device version

```sh
printf '%s\n' '{"current_os":"1.8","target_os":"2.0"}' > device.json
uv run dag-harness dag_harness.examples.device_validation:build_device_runner --params device.json --graph-after
```

The upgrade branch runs and the downgrade branch skips. Both feed the readiness check.

### Promote with an advisory

```sh
printf '%s\n' '{"ref":"v2.4.1","approved":true,"low_sev_advisory":true}' > release.json
uv run dag-harness dag_harness.examples.release_pipeline:build_release_runner --params release.json --workers 4
```

The scan reports INFO and promotion proceeds. Set `approved` to `false` to see the deployment steps skip.

### Quarantine a failed batch

```sh
printf '%s\n' '{"orders_invalid":true}' > data.json
uv run dag-harness dag_harness.examples.data_pipeline:build_data_runner --params data.json --graph-after
```

This example intentionally exits with code 1. Validation fails, publishing skips, and quarantine and cleanup still run. Replace the file contents with `{"drift_score":0.14}` for an advisory that allows publishing.

### Recover on the second iteration

```sh
printf '%s\n' '{"converge_on_iteration":2}' > convergence.json
uv run dag-harness dag_harness.examples.convergence_loop:build_convergence_runner --params convergence.json --attempts
```

The loop remediates after the first failure, then succeeds with an overall INFO result.

### Use presets from Python

The example modules also expose dictionaries such as `DEVICE_SCENARIOS`, `RELEASE_SCENARIOS`, `DATA_SCENARIOS`, and `CONVERGENCE_SCENARIOS`.

```python
from dag_harness.examples import DATA_SCENARIOS, build_data_runner

report = build_data_runner().run(params=DATA_SCENARIOS["drift"])
print(report.overall_outcome)
```

See [Build Your Own Suite](your-own-suite.md) for the fifth example, which passes JSON between steps and renders both graph views. The [CLI reference](cli.md) covers all output modes.
