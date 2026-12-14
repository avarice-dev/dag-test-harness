# Documentation

`dag-test-harness` separates its domain-agnostic DAG engine (`src/dag_harness/models.py`, `runner.py`, `render.py`) from the bundled reference pipelines (`src/dag_harness/examples/`). Start with the guide that matches what you need:

| Document | What it covers |
|---|---|
| [Build Your Own Suite](your-own-suite.md) | Python factory walkthrough with inter-step JSON and output for both graph modes |
| [Reference Examples](examples.md) | Topologies and commands for the four bundled suites |
| [CLI Reference](cli.md) | Flags, modes, and exit codes |
| [Extension Guide](extensibility.md) | Step contracts, control flow, observers, artifacts, and report schema |
| [`../README.md`](../README.md) | Project overview, `Outcome` semantics, minimal Python snippet, and quick start |
