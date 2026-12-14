# Documentation

`dag-test-harness` separates its domain-agnostic DAG engine (`src/dag_harness/models.py`, `runner.py`, `render.py`) from the bundled reference pipelines (`src/dag_harness/examples/`). Start with the guide that matches what you need:

| Document | What it covers |
|---|---|
| [Build Your Own Suite](your-own-suite.md) | Python factory walkthrough with inter-step JSON and output for both graph modes |
| [Design Choices](design.md) | Scheduling, ancestor visibility, event handling, and the reasons behind the runner’s scope |
| [Reference Examples](examples.md) | Example graphs, parameters, and commands |
| [CLI Reference](cli.md) | Flags, modes, and exit codes |
| [Extension Guide](extensibility.md) | Step contracts, control flow, run events, artifacts, and report schema |
| [`../README.md`](../README.md) | Project overview, `Outcome` semantics, minimal Python snippet, and quick start |
