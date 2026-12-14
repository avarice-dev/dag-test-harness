# Reference Examples and CLI Reference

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

## Terminal Graph Rendering

Static topology (`uv run dag-harness --example data --graph`):

```text
DAG (9 steps, 5 layers)
=======================
Layer 0 (roots) [parallel x3]
  ├── fetch_orders
  │     feeds: validate_orders
  ├── fetch_users
  │     feeds: validate_users
  └── fetch_inventory
        feeds: join_and_enrich
Layer 1 [parallel x2]
  ├── validate_orders
  │     needs: fetch_orders | feeds: join_and_enrich
  └── validate_users
        needs: fetch_users | feeds: join_and_enrich
Layer 2
  └── join_and_enrich
        needs: validate_orders, validate_users, fetch_inventory | feeds: publish_warehouse, quarantine_batch
Layer 3 [parallel x2]
  ├── publish_warehouse
  │     needs: join_and_enrich | feeds: cleanup_staging
  └── quarantine_batch  (gated; always_run)
        needs: join_and_enrich | feeds: cleanup_staging
Layer 4
  └── cleanup_staging  (always_run)
        needs: publish_warehouse, quarantine_batch
```

Annotated with live run outcomes (`print(runner.render_graph(report))`):

```text
DAG (9 steps, 5 layers) | overall: FAIL
=======================================
Layer 0 (roots) [parallel x3]
  ├── [PASS] fetch_orders (0.0ms)
  │     feeds: validate_orders
  ├── [PASS] fetch_users (0.0ms)
  │     feeds: validate_users
  └── [PASS] fetch_inventory (0.0ms)
        feeds: join_and_enrich
Layer 1 [parallel x2]
  ├── [FAIL] validate_orders (0.0ms)
  │     needs: fetch_orders | feeds: join_and_enrich
  └── [PASS] validate_users (0.0ms)
        needs: fetch_users | feeds: join_and_enrich
Layer 2
  └── [SKIPPED] join_and_enrich
        needs: validate_orders, validate_users, fetch_inventory | feeds: publish_warehouse, quarantine_batch
Layer 3 [parallel x2]
  ├── [SKIPPED] publish_warehouse
  │     needs: join_and_enrich | feeds: cleanup_staging
  └── [PASS] quarantine_batch (0.0ms)  (gated; always_run)
        needs: join_and_enrich | feeds: cleanup_staging
Layer 4
  └── [PASS] cleanup_staging (0.0ms)  (always_run)
        needs: publish_warehouse, quarantine_batch
```

## Custom Suite with JSON Artifacts

The [JSON suite](../src/dag_harness/examples/json_suite.py) loads two JSON probes, validates their outputs, retries delivery through a bounded loop, and collects available readings in an always-run summary.

```sh
uv run dag-harness --factory dag_harness.examples.json_suite:build_runner \
  --workers 2 --context-scope ancestors --artifacts artifacts --attempts --graph-after
```

The default run reports INFO after delivery recovers on the second iteration. The command prints the run's artifact directory, loop attempts, and annotated graph. Pass `--params` with a JSON object file such as `{"publish": false}` to see a gate skip and its structured reason. Use `--json` in place of `--graph-after` to export the report.

## CLI Reference

| Option | Behavior |
|---|---|
| `--list` | List the four built-in examples and their scenarios. |
| `--example NAME` | Select `device`, `release`, `data`, or `convergence`. The default is `device`. |
| `--scenario NAME` | Choose a preset for the selected built-in example. |
| `--factory MODULE:CALLABLE` | Load a custom suite through an importable zero-argument factory. |
| `--params PATH` | Pass a UTF-8 JSON object to a custom suite as run parameters. |
| `--workers N` | Set the worker limit. The default is one. |
| `--context-scope {completed,ancestors}` | Preserve completed-batch visibility or restrict results to ancestors and enable continuous scheduling with multiple workers. |
| `--trace PATH` | Write a JSONL record per completed top-level step. |
| `--artifacts PATH` | Create a run-specific child of this directory for per-step JSON payloads. |
| `--graph` | Render the topology and exit without running steps. |
| `--graph-after` | Run and render the outcome-annotated graph. |
| `--json` | Emit the completed run report to stdout and route printed suite progress to stderr. |
| `--attempts` | Include attempt history in JSON or display retries and nested attempts in the human-readable summary. |

Use either `--example` or `--factory`. The output options `--graph`, `--graph-after`, and `--json` are mutually exclusive. Exit code is `0` for PASS, INFO, and SKIPPED, `1` for FAIL or ERROR, and `2` for usage and factory loading errors.
