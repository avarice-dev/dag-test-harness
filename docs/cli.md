# CLI Reference

The `dag-harness` CLI is a thin wrapper for previewing or running any importable suite factory.

```text
uv run dag-harness MODULE:CALLABLE [options]
```

`MODULE:CALLABLE` names an importable, zero-argument factory that returns a `GraphRunner`.

## Output Modes

Choose at most one output mode per invocation.

| Mode | Runs steps? | Standard output |
|---|---|---|
| Default | Yes | Step summaries and overall outcome |
| `--graph` | No | Static layered DAG topology |
| `--graph-after` | Yes | Execution summary followed by the outcome-annotated graph |
| `--json` | Yes | Machine-readable JSON report (suite `stdout` is redirected to `stderr`) |

## Run Options

| Option | Behavior |
|---|---|
| `--params PATH` | Read run parameters from a UTF-8 JSON object file |
| `--workers N` | Set the concurrency limit (default: `1`) |
| `--trace PATH` | Write one JSONL record per completed top-level step |
| `--artifacts PATH` | Create a run-specific child directory (`run-*`) for per-step JSON payloads |
| `--attempts` | Include attempt history in JSON output, or print retries and nested loop attempts in the summary |

## Exit Codes

| Code | Meaning |
|---|---|
| `0` | `PASS`, `INFO`, `SKIPPED`, or successful `--graph` preview |
| `1` | `FAIL` or `ERROR` |
| `2` | Invalid arguments, factory load error, or invalid parameter file |

See [Build Your Own Suite](your-own-suite.md) for a walkthrough or [Reference Examples](examples.md) for runnable commands.
