# Documentation

`dag-test-harness` separates its domain-agnostic DAG engine (`src/dag_harness/models.py`, `runner.py`, `render.py`) from the bundled reference pipelines (`src/dag_harness/examples/`). Start with the guide that matches what you need:

| Document | What it covers |
|---|---|
| [`extensibility.md`](extensibility.md) | Defining custom steps, static/runtime `produces`/`consumes` contracts, control-flow patterns (`when`, `skip_on_upstream_skip`, `always_run`, `loop_step`), `RunObserver` hooks, inter-step JSON artifacts, and replacing the bundled examples |
| [`examples.md`](examples.md) | ASCII DAG diagrams for all four reference topologies (`device`, `release`, `data`, `convergence`), static and annotated terminal graph output, and the full `dag-harness` CLI reference |
| [`../README.md`](../README.md) | Project overview, `Outcome` semantics, minimal Python snippet, and quick start |

## Running Locally

```bash
uv run dag-harness --list
uv run dag-harness --example data --graph
uv run python -m unittest discover -s tests -v
```
