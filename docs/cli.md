# CLI Reference

Run `uv run dag-harness --help` for command-line help. See [Build Your Own Suite](your-own-suite.md) for a factory walkthrough and sample graph output.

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
