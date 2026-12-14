# CLI Reference

```text
uv run dag-harness MODULE:CALLABLE [options]
```

`MODULE:CALLABLE` names an importable, zero-argument factory that returns a `GraphRunner`.

## Output modes

Choose one mode per invocation.

| Mode | Runs steps? | Standard output |
|---|---|---|
| Default | Yes | Step summaries and overall outcome |
| `--graph` | No | Static topology |
| `--graph-after` | Yes | Summary followed by the annotated graph |
| `--json` | Yes | JSON report. Printed suite progress goes to stderr |

## Run options

| Option | Behavior |
|---|---|
| `--params PATH` | Read run parameters from a UTF-8 file containing a JSON object. |
| `--workers N` | Set the worker limit. The default is one. |
| `--trace PATH` | Write a JSONL record per completed top-level step. |
| `--artifacts PATH` | Create a run-specific child of this directory for per-step JSON payloads. |
| `--attempts` | Include attempt history in JSON or display retries and nested attempts in the human-readable summary. |

## Exit codes

| Code | Meaning |
|---|---|
| 0 | PASS, INFO, SKIPPED or successful graph preview |
| 1 | FAIL or ERROR |
| 2 | Invalid arguments, factory or parameter file |

[Build Your Own Suite](your-own-suite.md) · [Reference Examples](examples.md)
