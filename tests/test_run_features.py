from __future__ import annotations

import json
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import patch

from dag_harness import GraphRunner, Outcome, RunContext, SkipReason, Step, StepResult, loop_step
from dag_harness._artifacts import publish_artifact
from dag_harness.cli import main

FACTORY = "dag_harness.examples.json_suite:build_runner"


def passed(_: RunContext) -> StepResult:
    return StepResult(Outcome.PASS)


class TestArtifacts(unittest.TestCase):
    def test_reused_parent_never_exposes_skipped_producer_file(self) -> None:
        def read(ctx: RunContext) -> StepResult:
            return StepResult(Outcome.PASS, data=ctx.read_json("probe"))

        runner = GraphRunner([
            Step("probe", lambda _: StepResult(Outcome.PASS, data={"value": 1}),
                 when=lambda ctx: ctx.params["enabled"]),
            Step("read", read, needs=("probe",)),
        ])
        with tempfile.TemporaryDirectory() as tmp:
            parent = Path(tmp)
            first = runner.run({"enabled": True}, artifact_dir=parent)
            second = runner.run({"enabled": False}, artifact_dir=parent)
            self.assertNotEqual(first.artifact_dir, second.artifact_dir)
            self.assertEqual(first.results["read"].data, {"value": 1})
            self.assertEqual(second.results["read"].data, {})
            self.assertFalse((second.artifact_dir / "probe.json").exists())

    def test_concurrent_runs_and_unsafe_artifact_names(self) -> None:
        ids = ("a", "A", "../escape", "CON", "~2")
        runner = GraphRunner([
            *(Step(sid, lambda _, value=sid: StepResult(Outcome.PASS, data={"id": value}))
              for sid in ids),
            Step("read", lambda ctx: StepResult(
                Outcome.PASS, data={sid: str(ctx.artifact_path(sid)) for sid in ids}
            ), needs=ids),
        ])
        with tempfile.TemporaryDirectory() as tmp, ThreadPoolExecutor(2) as pool:
            parent = Path(tmp)
            first, second = [
                future.result()
                for future in [pool.submit(runner.run, artifact_dir=parent) for _ in range(2)]
            ]
            self.assertNotEqual(first.artifact_dir, second.artifact_dir)
            for report in (first, second):
                paths = report.results["read"].data
                self.assertEqual(len({name.casefold() for name in paths.values()}), len(ids))
                for sid, path in paths.items():
                    file = Path(path)
                    self.assertEqual(file.parent, report.artifact_dir)
                    self.assertEqual(json.loads(file.read_text(encoding="utf-8")), {"id": sid})

    def test_only_final_attempt_is_published_and_write_errors_do_not_retry(self) -> None:
        calls = 0

        def flaky(_: RunContext) -> StepResult:
            nonlocal calls
            calls += 1
            outcome = Outcome.FAIL if calls == 1 else Outcome.PASS
            return StepResult(outcome, data={"call": calls})

        runner = GraphRunner([
            Step("flaky", flaky, max_attempts=3),
            Step("cleanup", passed, needs=("flaky",), always_run=True),
        ])
        with tempfile.TemporaryDirectory() as tmp:
            parent = Path(tmp)
            with patch("dag_harness.runner.publish_artifact", wraps=publish_artifact) as write:
                report = runner.run(artifact_dir=parent)
                writes = [payload for path, payload in (call.args for call in write.call_args_list)
                          if path.name == "flaky.json"]
                self.assertEqual([json.loads(payload) for payload in writes], [{"call": 2}])
            self.assertEqual(report.results["flaky"].attempts, 2)
            original_replace = Path.replace

            def replace_file(path: Path, target: Path) -> Path:
                if target.name == "flaky.json":
                    raise OSError("write denied")
                return original_replace(path, target)

            with patch.object(Path, "replace", replace_file):
                events = []
                failed = runner.run(artifact_dir=parent, on_event=events.append)
                self.assertEqual(
                    [(event.kind, event.outcome) for event in events if event.step_path == ("flaky",)],
                    [("step_started", None), ("attempt_finished", Outcome.PASS),
                     ("step_finished", Outcome.ERROR)],
                )
                self.assertEqual(failed.results["flaky"].outcome, Outcome.ERROR)
                self.assertEqual(failed.results["flaky"].attempts, 1)
                self.assertEqual(failed.results["cleanup"].outcome, Outcome.PASS)
                self.assertEqual([path.name for path in failed.artifact_dir.iterdir()], ["cleanup.json"])
            self.assertEqual(calls, 3)


class TestDiagnostics(unittest.TestCase):
    def test_events_are_opt_in_and_accept_one_callable(self) -> None:
        runner = GraphRunner([Step("probe", passed)])
        with patch("dag_harness.runner.RunEvent") as event:
            self.assertEqual(runner.run().overall_outcome, Outcome.PASS)
            event.assert_not_called()
        with self.assertRaisesRegex(TypeError, "on_event"):
            runner.run(on_event=[print])

    def test_skip_reasons_and_report_history(self) -> None:
        reason = SkipReason("step_skipped")
        runner = GraphRunner([
            Step("gate", passed, when=lambda _: False),
            Step("cascade", passed, needs=("gate",), skip_on_upstream_skip=True),
            Step("fail", lambda _: StepResult(Outcome.FAIL), max_attempts=2),
            Step("blocked", passed, needs=("fail",)),
            Step("transitive", passed, needs=("blocked",)),
            Step("custom", lambda _: StepResult(Outcome.SKIPPED, skip_reason=reason)),
            Step("cleanup", passed, needs=("transitive",), always_run=True),
        ])
        self.assertNotIn("attempt_history", runner.run().to_dict())
        report = runner.run(include_attempts=True)
        payload = json.loads(report.to_json())
        self.assertEqual(payload["schema_version"], "2")
        self.assertEqual(payload["steps"]["gate"]["skip_reason"]["code"], "gate_false")
        self.assertEqual(payload["steps"]["cascade"]["skip_reason"], {
            "code": "upstream_skipped", "upstream_step_ids": ["gate"],
        })
        self.assertEqual(payload["steps"]["transitive"]["skip_reason"], {
            "code": "upstream_blocked", "upstream_step_ids": ["blocked"],
        })
        self.assertEqual(report.results["custom"].skip_reason, reason)
        self.assertEqual(report.results["cleanup"].outcome, Outcome.PASS)
        failed = [item for item in payload["attempt_history"] if item["step_path"] == ["fail"]]
        self.assertEqual([item["attempt"] for item in failed], [1, 2])
        self.assertTrue(all(item["duration_ms"] >= 0 for item in failed))
        self.assertIn("skip: upstream_blocked (blocked)", runner.render_graph(report))
        self.assertEqual(GraphRunner([]).run(include_attempts=True).to_dict()["attempt_history"], [])

    def test_direct_skip_and_gate_exception_have_distinct_attempt_counts(self) -> None:
        runner = GraphRunner([
            Step("skip", lambda _: StepResult(Outcome.SKIPPED)),
            Step("gate", passed, when=lambda ctx: ctx.params["missing"]),
            Step("blocked", passed, needs=("gate",)),
        ])
        events = []
        report = runner.run(on_event=events.append, include_attempts=True)
        self.assertEqual(report.results["skip"].skip_reason, SkipReason("step_skipped"))
        self.assertEqual(report.results["gate"].outcome, Outcome.ERROR)
        self.assertEqual([e.step_path for e in report.attempt_history], [("skip",)])
        for sid in ("gate", "blocked"):
            kinds = [e.kind for e in events if e.step_path == (sid,)]
            self.assertEqual(kinds, ["step_started", "step_finished"])
            self.assertEqual(report.results[sid].attempts, 0)

    def test_nested_events_and_subscriber_failure(self) -> None:
        cleanup = threading.Event()
        inner = loop_step(
            id="inner", body=[Step("gate", passed, when=lambda _: False)], max_iterations=1,
        )
        runner = GraphRunner([
            loop_step(id="outer", body=[inner], max_iterations=2, until=lambda _: False),
            Step("cleanup", lambda _: cleanup.set() or StepResult(Outcome.PASS),
                 needs=("outer",), always_run=True),
        ])
        events = []
        report = runner.run(on_event=events.append, include_attempts=True)
        gates = [item for item in events if item.step_path == ("outer", "inner", "gate")]
        self.assertEqual([item.kind for item in gates], ["step_started", "step_finished"] * 2)
        self.assertEqual([item.loop_iterations for item in gates], [(1, 1)] * 2 + [(2, 1)] * 2)
        self.assertEqual([item.outcome for item in gates], [None, Outcome.SKIPPED] * 2)
        inner_events = [item.kind for item in events if item.step_path == ("outer", "inner")]
        self.assertEqual(inner_events, ["step_started", "attempt_finished", "step_finished"] * 2)
        self.assertEqual(report.attempt_history, tuple(
            item for item in events if item.kind == "attempt_finished"
        ))

        cleanup.clear()
        calls = []

        def broken(event) -> None:
            calls.append(event)
            raise RuntimeError("subscriber failed")

        with tempfile.TemporaryDirectory() as tmp:
            trace = Path(tmp) / "trace.jsonl"
            with self.assertRaisesRegex(RuntimeError, "subscriber failed"):
                runner.run(on_event=broken, trace_path=trace, max_workers=2)
            records = [json.loads(line) for line in trace.read_text().splitlines()]
            self.assertEqual([item["step_id"] for item in records], ["outer", "cleanup"])
        self.assertTrue(cleanup.is_set())
        self.assertEqual(len(calls), 1)


class TestScheduling(unittest.TestCase):
    def test_ready_child_runs_before_unrelated_slow_step_finishes(self) -> None:
        slow_started = threading.Event()
        child_started = threading.Event()
        overlap = []

        def slow(_: RunContext) -> StepResult:
            slow_started.set()
            overlap.append(child_started.wait(timeout=2))
            return StepResult(Outcome.PASS)

        def fast(_: RunContext) -> StepResult:
            if not slow_started.wait(timeout=2):
                raise RuntimeError("slow step did not start")
            return StepResult(Outcome.PASS)

        def child(ctx: RunContext) -> StepResult:
            child_started.set()
            return StepResult(Outcome.PASS, data={"unrelated_visible": ctx.has_result("slow")})

        runner = GraphRunner([Step("slow", slow), Step("fast", fast), Step("child", child, ("fast",))])
        report = runner.run(max_workers=2)
        self.assertEqual(overlap, [True])
        self.assertFalse(report.results["child"].data["unrelated_visible"])

    def test_only_ancestors_visible_across_worker_counts(self) -> None:
        def check(ctx: RunContext) -> StepResult:
            return StepResult(Outcome.PASS, data={
                "unrelated": ctx.has_result("unrelated"),
                "failed": ctx.any_failed(),
                "path_visible": ctx.artifact_path("unrelated") is not None,
                "root": ctx.read_json("root"),
            })

        runner = GraphRunner([
            Step("unrelated", lambda _: StepResult(Outcome.FAIL)),
            Step("root", lambda _: StepResult(Outcome.PASS, data={"value": 10})),
            Step("middle", passed, ("root",)),
            Step("check", check, ("middle",)),
        ])
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for workers in (1, 2):
                scoped = runner.run(max_workers=workers, artifact_dir=root)
                self.assertEqual(scoped.results["check"].data, {
                    "unrelated": False, "failed": False, "path_visible": False, "root": {"value": 10},
                })

    def test_contract_free_validation_and_deep_reverse_order_render(self) -> None:
        steps = [Step(str(i), passed, (str(i - 1),) if i else ()) for i in reversed(range(1200))]
        with patch.object(GraphRunner, "ancestors", side_effect=AssertionError("unneeded traversal")):
            runner = GraphRunner(steps)
        self.assertIn("DAG (1200 steps, 1200 layers)", runner.render_graph())


class TestFactoryCLI(unittest.TestCase):
    def test_json_suite_with_artifacts_params_and_attempts(self) -> None:
        with tempfile.TemporaryDirectory() as tmp, redirect_stdout(StringIO()) as stdout:
            parent = Path(tmp)
            params = parent / "params.json"
            params.write_text('{"limit": 45}', encoding="utf-8")
            code = main([
                FACTORY, "--params", str(params), "--artifacts", str(parent),
                "--workers", "2", "--attempts", "--json",
            ])
            payload = json.loads(stdout.getvalue())
            artifacts = Path(payload["artifact_dir"])
            self.assertEqual(code, 1)
            self.assertEqual(payload["steps"]["delivery"]["skip_reason"]["code"], "upstream_blocked")
            self.assertEqual(payload["steps"]["summary"]["data"]["temperatures"], {"east": 42})
            self.assertTrue(payload["attempt_history"])
            self.assertEqual(json.loads((artifacts / "east_probe.json").read_text())["target"], "east")

    def test_factory_graph_and_validation_errors(self) -> None:
        with redirect_stdout(StringIO()) as stdout:
            self.assertEqual(main([FACTORY, "--graph-after", "--attempts"]), 0)
            self.assertIn("delivery/verify (loop 1) attempt 1: FAIL", stdout.getvalue())
            self.assertIn("overall: INFO", stdout.getvalue())
        with redirect_stdout(StringIO()) as stdout:
            self.assertEqual(main([FACTORY, "--graph"]), 0)
            self.assertNotIn("Overall:", stdout.getvalue())
        for args in (
            ["invalid"],
            ["missing_suite:build"],
            ["dag_harness.examples.json_suite:demo_probe"],
            [FACTORY, "--example", "data"],
            [FACTORY, "--scenario", "clean"],
            [FACTORY, "--list"],
            [FACTORY, "--context-scope", "ancestors"],
            ["--factory", FACTORY],
            [FACTORY, "--graph-after", "--json"],
            [FACTORY, "--workers", "0"],
            [],
        ):
            with self.subTest(args=args), redirect_stderr(StringIO()), self.assertRaises(SystemExit) as caught:
                main(args)
            self.assertEqual(caught.exception.code, 2)

    def test_factory_json_keeps_suite_output_off_stdout(self) -> None:
        def noisy_probe(target: str) -> str:
            print(f"Reading {target}")
            return json.dumps({"target": target, "metrics": {"temperature": 42}})

        with (
            patch("dag_harness.examples.json_suite.demo_probe", noisy_probe),
            redirect_stdout(StringIO()) as stdout,
            redirect_stderr(StringIO()) as stderr,
        ):
            self.assertEqual(main([FACTORY, "--json"]), 0)
        self.assertEqual(json.loads(stdout.getvalue())["overall_outcome"], "info")
        self.assertIn("Reading east", stderr.getvalue())
