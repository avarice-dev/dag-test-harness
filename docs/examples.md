# Reference Examples

Each shell example writes a JSON parameter file in the current directory. Use `--graph` to inspect a suite before running it.

| Pattern | Example | Presets or parameters |
|---|---|---|
| Branch and rejoin | [Device validation](#device-validation) | `DEVICE_SCENARIOS` |
| Approval gate and skip cascade | [Release pipeline](#release-pipeline) | `RELEASE_SCENARIOS` |
| Parallel inputs and quarantine | [Data pipeline](#data-pipeline) | `DATA_SCENARIOS` |
| Bounded recovery | [Convergence loop](#convergence-loop) | `CONVERGENCE_SCENARIOS` |
| JSON exchange and annotated graphs | [Build Your Own Suite](your-own-suite.md) | `limit` and `publish` parameters |

## Device validation

```text
probe_device --+--> upgrade_os ---+
               |                  +--> verify_os_ready
               +--> downgrade_os -+          |
                                             v
                                      deploy_software
                                             |
                   +-------------------------+
                   v                         v
            check_functional          check_telemetry
                   |                         |
                   +--> collect_diagnostics <+
                                |
                                v
                         teardown_device
```

```sh
printf '%s\n' '{"current_os":"1.8","target_os":"2.0"}' > device.json
uv run dag-harness dag_harness.examples.device_validation:build_device_runner --params device.json --graph-after
```

| Version comparison | Branch before `verify_os_ready` |
|---|---|
| Current below target, as above | `upgrade_os` |
| Current above target | `downgrade_os` |
| Versions match | Both branches skip |

The OS branches and readiness check each allow two attempts. Diagnostics run on failure or INFO. Teardown always runs. [Device source](../src/dag_harness/examples/device_validation.py)

## Release pipeline

```text
prepare --+--> lint ---------------+
          +--> unit_tests ---------+
          +--> integration_tests --+--> approval_gate
          +--> security_scan ------+          |
                                              v
notify <-- promote_prod <-- canary_soak <-- deploy_canary
```

```sh
printf '%s\n' '{"ref":"v2.4.1","approved":true,"low_sev_advisory":true}' > release.json
uv run dag-harness dag_harness.examples.release_pipeline:build_release_runner --params release.json --workers 4
```

| Parameter | Effect |
|---|---|
| `"low_sev_advisory": true` | The scan reports INFO and promotion can proceed |
| `"approved": false` | The gate skips and all three deployment steps skip |
| `"integration_fail": true` | The integration failure blocks approval and deployment |

Canary soak allows two attempts. Notification always runs. [Release source](../src/dag_harness/examples/release_pipeline.py)

## Data pipeline

```text
fetch_orders --> validate_orders --+
fetch_users ---> validate_users ---+--> join_and_enrich
fetch_inventory -------------------+          |
                                              |
                   +--------------------------+
                   v                          v
           publish_warehouse           quarantine_batch
                   |                          |
                   +----> cleanup_staging <---+
```

```sh
printf '%s\n' '{"orders_invalid":true}' > data.json
uv run dag-harness dag_harness.examples.data_pipeline:build_data_runner --params data.json --graph-after
```

| `data.json` | Publish | Quarantine | Cleanup | Outcome | Exit |
|---|---|---|---|---|---|
| `{"orders_invalid":true}` | Skip | Run | Run | FAIL | 1 |
| `{"drift_score":0.14}` | Run | Skip | Run | INFO | 0 |
| `{}` | Run | Skip | Run | PASS | 0 |

[Data source](../src/dag_harness/examples/data_pipeline.py)

## Convergence loop

```text
seed_environment --> converge_loop --> certify_result --> archive_report
                          |
                          +-- up to 3 iterations
                              apply_state --> run_verification --> remediate
```

```sh
printf '%s\n' '{"converge_on_iteration":2}' > convergence.json
uv run dag-harness dag_harness.examples.convergence_loop:build_convergence_runner --params convergence.json --attempts
```

| `converge_on_iteration` | Verification history | Certification | Outcome |
|---|---|---|---|
| `1` | PASS | Run | PASS |
| `2` | FAIL, PASS | Run | INFO |
| `99` | FAIL, FAIL, FAIL | Skip | FAIL |

Remediation runs after each failed verification. Archiving always runs. [Convergence source](../src/dag_harness/examples/convergence_loop.py)

## Use presets from Python

```python
from dag_harness.examples import DATA_SCENARIOS, build_data_runner

report = build_data_runner().run(params=DATA_SCENARIOS["drift"])
print(report.overall_outcome)
```

[CLI reference](cli.md)
