# Documentation

`dag-test-harness` separates its domain-agnostic DAG engine (`models.py`, `runner.py`, `render.py`) from the bundled reference suites (`examples/`). Pick the guide that matches what you need:

| Document | What it covers |
|---|---|
| [Build Your Own Suite](your-own-suite.md) | Importable factory walkthrough, inter-step JSON, and `--graph` / `--graph-after` output |
| [Reference Examples](examples.md) | Topologies, parameters, and runnable commands for the bundled suites |
| [CLI Reference](cli.md) | Output modes, run flags, and exit codes |
| [Extension Guide](extensibility.md) | Data contracts, control flow, `RunEvent` hooks, JSON artifacts, exports, and non-goals |
| [Design Choices](design.md) | Scheduling, ancestor visibility, event routing, artifact isolation, and scope trade-offs |
| [`../README.md`](../README.md) | Project overview, `Outcome` semantics, minimal Python snippet, and quick start |
