# Reference Examples

The bundled suites under [`src/dag_harness/examples/`](../src/dag_harness/examples/__init__.py) demonstrate common DAG patterns using the exact same `MODULE:CALLABLE` interface as user suites. Each shell snippet writes a small JSON parameter file in the current directory; add `--graph` to inspect any topology before running it.

| Pattern | Example | Python presets |
|---|---|---|
| Exclusive branch and rejoin | [Device validation](#device-validation) | `DEVICE_SCENARIOS` |
| Approval gate and skip cascade | [Release pipeline](#release-pipeline) | `RELEASE_SCENARIOS` |
| Multi-root fan-in and quarantine | [Data pipeline](#data-pipeline) | `DATA_SCENARIOS` |
| Bounded recovery loop | [Convergence loop](#convergence-loop) | `CONVERGENCE_SCENARIOS` |
| JSON exchange and annotated graphs | [Build Your Own Suite](your-own-suite.md) | `limit` and `publish` parameters |

## Device validation

Models hardware/OS provisioning with mutually exclusive upgrade/downgrade branches, retries on flaky steps, and conditional diagnostics before teardown.

```text
                  probe_device
                 /            \
       upgrade_os              downgrade_os
                 \            /
                 verify_os_ready
                       |
                 deploy_software
                 /             \
     check_functional       check_telemetry
                 \             /
           collect_diagnostics (always_run, on fail/info)
                       |
                 teardown_device (always_run)
```

```bash
printf '%s\n' '{"current_os":"1.8","target_os":"2.0"}' > device.json
uv run dag-harness dag_harness.examples.device_validation:build_device_runner \
  --params device.json --graph-after
```

| Version comparison | Branch before `verify_os_ready` |
|---|---|
| `current_os < target_os` (above) | `upgrade_os` |
| `current_os > target_os` | `downgrade_os` |
| `current_os == target_os` | Both branches skip |

`upgrade_os`, `downgrade_os`, and `verify_os_ready` allow two attempts each. Diagnostics run on failure or `INFO`; teardown always runs. Source: [device_validation.py](../src/dag_harness/examples/device_validation.py).

## Release pipeline

Models a CI/CD release flow with parallel verification, an approval gate that cascades skips across deployment stages, and an always-run notification step.

```text
                         prepare
            /         |            |             \
         lint    unit_tests  integration_tests  security_scan
            \         |            |             /
                      approval_gate (when: approved)
                            |
                      deploy_canary (skip_on_upstream_skip)
                            |
                       canary_soak  (skip_on_upstream_skip, retries=2)
                            |
                      promote_prod  (skip_on_upstream_skip)
                            |
                         notify     (always_run)
```

```bash
printf '%s\n' '{"ref":"v2.4.1","approved":true,"low_sev_advisory":true}' > release.json
uv run dag-harness dag_harness.examples.release_pipeline:build_release_runner \
  --params release.json --workers 4
```

| Parameter | Effect |
|---|---|
| `"low_sev_advisory": true` | `security_scan` reports `INFO`; promotion still proceeds |
| `"approved": false` | `approval_gate` skips and all three deployment steps cascade-skip |
| `"integration_fail": true` | Integration failure blocks approval and deployment; `notify` still runs |

Source: [release_pipeline.py](../src/dag_harness/examples/release_pipeline.py).

## Data pipeline

Models multi-root ingestion and validation feeding a join step, with a conditional quarantine path on failure and guaranteed staging cleanup.

```text
   fetch_orders       fetch_users      fetch_inventory
        |                  |                  |
  validate_orders    validate_users           |
         \                 |                 /
                    join_and_enrich
                    /             \
      publish_warehouse         quarantine_batch (always_run, on fail)
                    \             /
                    cleanup_staging (always_run)
```

```bash
printf '%s\n' '{"orders_invalid":true}' > data.json
uv run dag-harness dag_harness.examples.data_pipeline:build_data_runner \
  --params data.json --graph-after
```

| `data.json` | Publish | Quarantine | Cleanup | Outcome | Exit |
|---|---|---|---|---|---|
| `{"orders_invalid":true}` | Skip | Run | Run | `FAIL` | `1` |
| `{"drift_score":0.14}` | Run | Skip | Run | `INFO` | `0` |
| `{}` | Run | Skip | Run | `PASS` | `0` |

Source: [data_pipeline.py](../src/dag_harness/examples/data_pipeline.py).

## Convergence loop

Models a bounded multi-step apply/verify/remediate cycle inside an otherwise acyclic pipeline using `loop_step`.

```text
seed_environment ---> [ converge_loop (up to 3x) ] ---> certify_result ---> archive_report
                            |                                               (always_run)
                            v
                      apply_state ---> run_verification ---> remediate
                                                             (always_run, on fail)
```

```bash
printf '%s\n' '{"converge_on_iteration":2}' > convergence.json
uv run dag-harness dag_harness.examples.convergence_loop:build_convergence_runner \
  --params convergence.json --attempts
```

| `converge_on_iteration` | Verification history | Certification | Outcome |
|---|---|---|---|
| `1` | `PASS` | Run | `PASS` |
| `2` | `FAIL`, `PASS` | Run | `INFO` |
| `99` | `FAIL`, `FAIL`, `FAIL` | Skip | `FAIL` |

`remediate` runs after each failed verification; `archive_report` always runs. Source: [convergence_loop.py](../src/dag_harness/examples/convergence_loop.py).

## Use Presets from Python

Each example module exports its preset scenario dictionary for direct Python or `unittest` use:

```python
from dag_harness.examples import DATA_SCENARIOS, build_data_runner

report = build_data_runner().run(params=DATA_SCENARIOS["drift"])
print(report.overall_outcome)
```

See [CLI Reference](cli.md) for all flags or [Build Your Own Suite](your-own-suite.md) to write your own factory.
