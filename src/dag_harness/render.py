from __future__ import annotations

from graphlib import TopologicalSorter
from typing import TYPE_CHECKING

from .models import RunReport, Step

if TYPE_CHECKING:
    from .runner import GraphRunner


def _compute_layers(steps: dict[str, Step]) -> list[list[str]]:
    depths: dict[str, int] = {}
    sorter = TopologicalSorter({sid: step.needs for sid, step in steps.items()})
    for sid in sorter.static_order():
        depths[sid] = 1 + max((depths[dep] for dep in steps[sid].needs), default=-1)

    max_depth = max(depths.values(), default=-1)
    layers: list[list[str]] = [[] for _ in range(max_depth + 1)]
    for sid in steps:
        layers[depths[sid]].append(sid)
    return layers


def _step_tags(step: Step) -> list[str]:
    tags: list[str] = []
    if step.when is not None:
        tags.append("gated")
    if step.always_run:
        tags.append("always_run")
    if step.skip_on_upstream_skip:
        tags.append("skip_cascade")
    if step.max_attempts > 1:
        tags.append(f"retries={step.max_attempts}")
    if step.produces:
        tags.append(f"produces={','.join(step.produces)}")
    if step.consumes:
        refs = ",".join(f"{src}.{key}" for src, key in step.consumes)
        tags.append(f"consumes={refs}")
    return tags


def render_graph(runner: GraphRunner, report: RunReport | None = None) -> str:
    """Render a GraphRunner topology (and optional RunReport outcomes) for the terminal."""
    steps = dict(runner.steps)
    if not steps:
        return "(empty graph)"

    children: dict[str, list[str]] = {sid: [] for sid in steps}
    for sid, step in steps.items():
        for dep in step.needs:
            children[dep].append(sid)

    layers = _compute_layers(steps)
    lines: list[str] = []
    header = f"DAG ({len(steps)} steps, {len(layers)} layers)"
    if report is not None:
        header += f" | overall: {report.overall_outcome.value.upper()}"
    lines.append(header)
    lines.append("=" * len(header))

    for idx, layer in enumerate(layers):
        label = f"Layer {idx}" + (" (roots)" if idx == 0 else "")
        if len(layer) > 1:
            label += f" [parallel x{len(layer)}]"
        lines.append(label)
        for pos, sid in enumerate(layer):
            step = steps[sid]
            branch = "└──" if pos == len(layer) - 1 else "├──"
            cont = "   " if pos == len(layer) - 1 else "│  "

            if report is not None and sid in report.results:
                res = report.results[sid]
                badge = f"[{res.outcome.value.upper()}] "
                timing = f" ({res.duration_ms:.1f}ms)" if res.attempts > 0 else ""
            else:
                res = None
                badge = ""
                timing = ""

            tags = _step_tags(step)
            tag_str = f"  ({'; '.join(tags)})" if tags else ""
            lines.append(f"  {branch} {badge}{sid}{timing}{tag_str}")

            edges: list[str] = []
            if step.needs:
                edges.append(f"needs: {', '.join(step.needs)}")
            if children[sid]:
                edges.append(f"feeds: {', '.join(children[sid])}")
            if edges:
                lines.append(f"  {cont}   {' | '.join(edges)}")
            if res is not None and res.skip_reason is not None:
                reason = res.skip_reason
                upstream = ", ".join(reason.upstream_step_ids)
                detail = f" ({upstream})" if upstream else ""
                lines.append(f"  {cont}   skip: {reason.code}{detail}")

    return "\n".join(lines)
