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

## Run a bundled example

```sh
uv run dag-harness --list
uv run dag-harness --example data --scenario corrupt --graph-after
uv run dag-harness --example convergence --scenario healed --json
```

See [graph output in Build Your Own Suite](your-own-suite.md) and the [CLI reference](cli.md).
