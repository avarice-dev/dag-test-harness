# CLI Reference

```text
uv run dag-harness MODULE:CALLABLE [options]
```

The required positional argument names an importable zero-argument Python factory that returns a `GraphRunner`. See [Build Your Own Suite](your-own-suite.md) for both graph modes and [Reference Examples](examples.md) for runnable commands.

| Option | Behavior |
|---|---|
| `--params PATH` | Read run parameters from a UTF-8 file containing a JSON object. |
| `--workers N` | Set the worker limit. The default is one. |
| `--trace PATH` | Write a JSONL record per completed top-level step. |
| `--artifacts PATH` | Create a run-specific child of this directory for per-step JSON payloads. |
| `--graph` | Render the topology and exit without running steps. |
| `--graph-after` | Run and render the outcome-annotated graph. |
| `--json` | Emit the completed run report to stdout and route printed suite progress to stderr. |
| `--attempts` | Include attempt history in JSON or display retries and nested attempts in the human-readable summary. |

The output options `--graph`, `--graph-after`, and `--json` are mutually exclusive. Exit code is `0` for PASS, INFO, and SKIPPED, `1` for FAIL or ERROR, and `2` for usage, factory loading, or parameter errors.
