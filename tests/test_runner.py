from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from dag_harness import (
    REPORT_SCHEMA_VERSION,
    GraphError,
    GraphRunner,
    Outcome,
    RunContext,
    Step,
    StepResult,
)
from dag_harness.examples import (
    build_convergence_runner,
    build_data_runner,
    build_device_runner,
    build_release_runner,
)


class TestGraphValidation(unittest.TestCase):
    def test_rejects_unknown_dependency(self) -> None:
        with self.assertRaises(GraphError):
            GraphRunner([Step(id="a", needs=("missing",), run=lambda _: StepResult(Outcome.PASS))])

    def test_rejects_duplicate_step_id(self) -> None:
        with self.assertRaises(GraphError):
            GraphRunner([
                Step(id="a", run=lambda _: StepResult(Outcome.PASS)),
                Step(id="a", run=lambda _: StepResult(Outcome.PASS)),
            ])

    def test_rejects_cycle(self) -> None:
        with self.assertRaises(GraphError):
            GraphRunner([
                Step(id="a", needs=("b",), run=lambda _: StepResult(Outcome.PASS)),
                Step(id="b", needs=("a",), run=lambda _: StepResult(Outcome.PASS)),
            ])

    def test_rejects_consumes_from_non_ancestor(self) -> None:
        with self.assertRaises(GraphError):
            GraphRunner([
                Step(id="a", produces=("x",), run=lambda _: StepResult(Outcome.PASS, data={"x": 1})),
                Step(id="b", consumes=(("a", "x"),), run=lambda _: StepResult(Outcome.PASS)),
            ])

    def test_rejects_consumes_undeclared_key(self) -> None:
        with self.assertRaises(GraphError):
            GraphRunner([
                Step(id="a", produces=("x",), run=lambda _: StepResult(Outcome.PASS, data={"x": 1})),
                Step(
                    id="b",
                    needs=("a",),
                    consumes=(("a", "missing_key"),),
                    run=lambda _: StepResult(Outcome.PASS),
                ),
            ])


class TestContractsObserversAndJson(unittest.TestCase):
    def test_runtime_produces_violation_becomes_error_and_blocks(self) -> None:
        runner = GraphRunner([
            Step(
                id="producer",
                produces=("token",),
                run=lambda _: StepResult(Outcome.PASS, "forgot token", data={}),
            ),
            Step(
                id="consumer",
                needs=("producer",),
                consumes=(("producer", "token"),),
                run=lambda _: StepResult(Outcome.PASS),
            ),
        ])
        report = runner.run()
        self.assertEqual(report.results["producer"].outcome, Outcome.ERROR)
        self.assertIn("token", report.results["producer"].summary)
        self.assertEqual(report.results["consumer"].outcome, Outcome.SKIPPED)
        self.assertEqual(report.overall_outcome, Outcome.ERROR)

    def test_step_lifecycle(self) -> None:
        events = []
        runner = GraphRunner([
            Step("one", lambda _: StepResult(Outcome.PASS, "ok", {"value": 42})),
        ])
        report = runner.run(on_event=events.append)
        start, attempt, finish = events
        self.assertEqual(start.to_dict(), {
            "kind": "step_started", "step_path": ["one"], "loop_iterations": [],
        })
        self.assertEqual(attempt.kind, "attempt_finished")
        self.assertEqual(attempt.attempt, 1)
        self.assertIsNone(attempt.result)
        self.assertEqual(finish.kind, "step_finished")
        self.assertIs(finish.result, report.results["one"])
        self.assertIsNone(finish.attempt)
        self.assertNotIn("result", finish.to_dict())
        for event in (attempt, finish):
            self.assertEqual(event.step_path, ("one",))
            self.assertEqual(event.outcome, Outcome.PASS)
            self.assertEqual(event.summary, "ok")
            self.assertGreaterEqual(event.duration_ms, 0)

    def test_report_and_topology_json_serialization(self) -> None:
        runner = GraphRunner([
            Step(id="a", produces=("k",), run=lambda _: StepResult(Outcome.PASS, data={"k": 42})),
            Step(
                id="b",
                needs=("a",),
                consumes=(("a", "k"),),
                run=lambda ctx: StepResult(Outcome.PASS, data={"v": ctx.data("a", "k")}),
            ),
        ])
        topo = runner.to_dict()
        self.assertEqual(topo["steps"][0]["produces"], ["k"])
        self.assertEqual(topo["steps"][1]["consumes"], [["a", "k"]])

        report = runner.run()
        parsed = json.loads(report.to_json())
        self.assertEqual(parsed["schema_version"], REPORT_SCHEMA_VERSION)
        self.assertEqual(parsed["overall_outcome"], "pass")
        self.assertEqual(parsed["steps"]["b"]["data"]["v"], 42)
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "report.json"
            report.write_json(out)
            self.assertEqual(json.loads(out.read_text(encoding="utf-8")), parsed)

    def test_render_graph_static_and_with_report(self) -> None:
        runner = build_data_runner()
        static = runner.render_graph()
        self.assertIn("DAG (9 steps, 5 layers)", static)
        self.assertIn("Layer 0 (roots) [parallel x3]", static)
        self.assertIn("quarantine_batch  (gated; always_run)", static)

        report = runner.run(params={"batch_id": "2026-12-13", "orders_invalid": True})
        annotated = runner.render_graph(report)
        self.assertIn("overall: FAIL", annotated)
        self.assertIn("[FAIL] validate_orders", annotated)
        self.assertIn("[SKIPPED] publish_warehouse", annotated)
        self.assertIn("[PASS] quarantine_batch", annotated)

    def test_inter_step_json_artifacts_and_from_json(self) -> None:
        def produce_step(_: RunContext) -> StepResult:
            return StepResult.from_json(
                Outcome.PASS,
                '{"host": "dut-01", "metrics": {"temp_c": 42}}',
                summary="parsed tool JSON",
            )

        def consume_step(ctx: RunContext) -> StepResult:
            artifact = ctx.artifact_path("probe")
            assert artifact is not None and artifact.is_file()
            payload = ctx.read_json("probe")
            return StepResult(
                Outcome.PASS,
                summary=f"read {payload['host']}",
                data={"temp_c": payload["metrics"]["temp_c"]},
            )

        runner = GraphRunner([
            Step(id="probe", produces=("host", "metrics"), run=produce_step),
            Step(
                id="analyze",
                needs=("probe",),
                consumes=(("probe", "host"), ("probe", "metrics")),
                run=consume_step,
            ),
        ])
        with tempfile.TemporaryDirectory() as tmp:
            art_dir = Path(tmp) / "artifacts"
            report = runner.run(artifact_dir=art_dir)
            self.assertEqual(report.overall_outcome, Outcome.PASS)
            self.assertEqual(report.results["analyze"].data["temp_c"], 42)
            self.assertIsNotNone(report.artifact_dir)
            self.assertEqual(report.artifact_dir.parent, art_dir)
            self.assertTrue((report.artifact_dir / "probe.json").is_file())
            self.assertTrue((report.artifact_dir / "analyze.json").is_file())

    def test_unserializable_json_artifact_becomes_error(self) -> None:
        runner = GraphRunner([
            Step(id="bad", run=lambda _: StepResult(Outcome.PASS, data={"bad": object()})),
        ])
        with tempfile.TemporaryDirectory() as tmp:
            report = runner.run(artifact_dir=Path(tmp))
            self.assertEqual(report.results["bad"].outcome, Outcome.ERROR)
            self.assertIn("JSON artifact serialization failed", report.results["bad"].summary)


class TestRunnerSemantics(unittest.TestCase):
    def test_info_does_not_block_downstream_and_surfaces_overall(self) -> None:
        runner = GraphRunner([
            Step(
                id="first",
                run=lambda _: StepResult(Outcome.INFO, "non-fatal advisory", data={"note": "warm"}),
            ),
            Step(
                id="second",
                needs=("first",),
                run=lambda ctx: StepResult(
                    Outcome.PASS,
                    f"saw {ctx.data('first', 'note')}",
                ),
            ),
        ])
        report = runner.run()
        self.assertEqual(report.results["first"].outcome, Outcome.INFO)
        self.assertEqual(report.results["second"].outcome, Outcome.PASS)
        self.assertEqual(report.results["second"].summary, "saw warm")
        self.assertEqual(report.overall_outcome, Outcome.INFO)

    def test_fail_blocks_normal_steps_but_not_always_run_teardown(self) -> None:
        runner = GraphRunner([
            Step(id="prep", run=lambda _: StepResult(Outcome.FAIL, "boom")),
            Step(id="work", needs=("prep",), run=lambda _: StepResult(Outcome.PASS)),
            Step(
                id="teardown",
                needs=("work",),
                always_run=True,
                run=lambda ctx: StepResult(
                    Outcome.PASS,
                    f"cleaned up (failed={ctx.any_failed()})",
                ),
            ),
        ])
        report = runner.run()
        self.assertEqual(report.results["prep"].outcome, Outcome.FAIL)
        self.assertEqual(report.results["work"].outcome, Outcome.SKIPPED)
        self.assertEqual(report.results["teardown"].outcome, Outcome.PASS)
        self.assertEqual(report.overall_outcome, Outcome.FAIL)

    def test_bounded_retries_recover_flaky_step(self) -> None:
        calls = {"n": 0}

        def flaky(_: RunContext) -> StepResult:
            calls["n"] += 1
            if calls["n"] < 2:
                return StepResult(Outcome.FAIL, "transient timeout")
            return StepResult(Outcome.PASS, "recovered")

        runner = GraphRunner([Step(id="boot", max_attempts=3, run=flaky)])
        report = runner.run()
        self.assertEqual(report.results["boot"].outcome, Outcome.PASS)
        self.assertEqual(report.results["boot"].attempts, 2)

    def test_unhandled_exception_becomes_error_outcome(self) -> None:
        def explode(_: RunContext) -> StepResult:
            raise RuntimeError("connection lost")

        runner = GraphRunner([Step(id="probe", run=explode)])
        report = runner.run()
        self.assertEqual(report.results["probe"].outcome, Outcome.ERROR)
        self.assertIn("connection lost", report.results["probe"].summary)
        self.assertEqual(report.overall_outcome, Outcome.ERROR)

    def test_jsonl_trace_written(self) -> None:
        runner = build_device_runner()
        with tempfile.TemporaryDirectory() as tmp:
            trace = Path(tmp) / "trace.jsonl"
            report = runner.run(params={"current_os": "1.8", "target_os": "2.0"}, trace_path=trace)
            lines = [json.loads(line) for line in trace.read_text(encoding="utf-8").splitlines()]
            self.assertEqual(len(lines), len(report.execution_order))
            self.assertEqual(lines, [
                {"step_id": sid, **report.results[sid].to_dict()} for sid in report.execution_order
            ])


class TestDeviceExample(unittest.TestCase):
    def test_upgrade_scenario(self) -> None:
        report = build_device_runner().run(params={"current_os": "1.8", "target_os": "2.0"})
        self.assertEqual(report.overall_outcome, Outcome.PASS)
        self.assertEqual(report.results["upgrade_os"].outcome, Outcome.PASS)
        self.assertEqual(report.results["downgrade_os"].outcome, Outcome.SKIPPED)
        self.assertEqual(report.results["collect_diagnostics"].outcome, Outcome.SKIPPED)
        self.assertEqual(report.results["teardown_device"].outcome, Outcome.PASS)

    def test_downgrade_fallback_surfaces_info_and_collects_diagnostics(self) -> None:
        report = build_device_runner().run(
            params={"current_os": "2.2", "target_os": "2.0", "downgrade_fallback": True},
            max_workers=2,
        )
        self.assertEqual(report.overall_outcome, Outcome.INFO)
        self.assertEqual(report.results["upgrade_os"].outcome, Outcome.SKIPPED)
        self.assertEqual(report.results["downgrade_os"].outcome, Outcome.INFO)
        self.assertEqual(report.results["collect_diagnostics"].outcome, Outcome.PASS)
        self.assertEqual(report.results["teardown_device"].outcome, Outcome.PASS)

    def test_functional_failure_collects_diagnostics_and_tears_down(self) -> None:
        report = build_device_runner().run(
            params={"current_os": "2.0", "target_os": "2.0", "simulate_fail": True},
            max_workers=2,
        )
        self.assertEqual(report.overall_outcome, Outcome.FAIL)
        self.assertEqual(report.results["check_functional"].outcome, Outcome.FAIL)
        self.assertEqual(report.results["collect_diagnostics"].outcome, Outcome.PASS)
        self.assertEqual(report.results["teardown_device"].outcome, Outcome.PASS)


class TestReleaseExample(unittest.TestCase):
    def test_advisory_does_not_block_gate_or_promotion(self) -> None:
        report = build_release_runner().run(
            params={"ref": "v2.4.1", "approved": True, "low_sev_advisory": True},
            max_workers=4,
        )
        self.assertEqual(report.overall_outcome, Outcome.INFO)
        self.assertEqual(report.results["security_scan"].outcome, Outcome.INFO)
        self.assertEqual(report.results["promote_prod"].outcome, Outcome.PASS)
        self.assertEqual(report.results["notify"].data["reported_status"], "INFO")

    def test_dry_run_cascades_skip_across_deploy_chain(self) -> None:
        report = build_release_runner().run(params={"ref": "pr-412", "approved": False})
        self.assertEqual(report.overall_outcome, Outcome.PASS)
        for sid in ("approval_gate", "deploy_canary", "canary_soak", "promote_prod"):
            self.assertEqual(report.results[sid].outcome, Outcome.SKIPPED)
        self.assertEqual(report.results["notify"].outcome, Outcome.PASS)

    def test_integration_failure_blocks_gate_but_notifies(self) -> None:
        report = build_release_runner().run(
            params={"ref": "v2.4.2", "approved": True, "integration_fail": True},
        )
        self.assertEqual(report.overall_outcome, Outcome.FAIL)
        self.assertEqual(report.results["approval_gate"].outcome, Outcome.SKIPPED)
        self.assertEqual(report.results["promote_prod"].outcome, Outcome.SKIPPED)
        self.assertEqual(report.results["notify"].data["reported_status"], "FAILED")


class TestDataExample(unittest.TestCase):
    def test_multi_root_drift_publishes_with_info_and_skips_quarantine(self) -> None:
        report = build_data_runner().run(
            params={"batch_id": "2026-12-13", "drift_score": 0.14},
            max_workers=3,
        )
        self.assertEqual(report.overall_outcome, Outcome.INFO)
        self.assertEqual(report.results["join_and_enrich"].outcome, Outcome.INFO)
        self.assertEqual(report.results["publish_warehouse"].outcome, Outcome.PASS)
        self.assertEqual(report.results["quarantine_batch"].outcome, Outcome.SKIPPED)
        self.assertEqual(report.results["cleanup_staging"].outcome, Outcome.PASS)

    def test_corrupt_orders_quarantines_instead_of_publishing(self) -> None:
        report = build_data_runner().run(
            params={"batch_id": "2026-12-13", "orders_invalid": True},
            max_workers=3,
        )
        self.assertEqual(report.overall_outcome, Outcome.FAIL)
        self.assertEqual(report.results["join_and_enrich"].outcome, Outcome.SKIPPED)
        self.assertEqual(report.results["publish_warehouse"].outcome, Outcome.SKIPPED)
        self.assertEqual(report.results["quarantine_batch"].outcome, Outcome.PASS)
        self.assertEqual(report.results["cleanup_staging"].outcome, Outcome.PASS)


class TestConvergenceExample(unittest.TestCase):
    def test_converges_on_first_try_with_pass(self) -> None:
        report = build_convergence_runner().run(params={"converge_on_iteration": 1})
        self.assertEqual(report.overall_outcome, Outcome.PASS)
        self.assertEqual(report.results["converge_loop"].outcome, Outcome.PASS)
        self.assertEqual(report.results["converge_loop"].data["count"], 1)
        self.assertEqual(report.results["certify_result"].outcome, Outcome.PASS)

    def test_heals_on_second_iteration_with_info(self) -> None:
        report = build_convergence_runner().run(params={"converge_on_iteration": 2})
        self.assertEqual(report.overall_outcome, Outcome.INFO)
        self.assertEqual(report.results["converge_loop"].outcome, Outcome.INFO)
        self.assertEqual(report.results["converge_loop"].data["count"], 2)
        self.assertEqual(report.results["certify_result"].outcome, Outcome.PASS)

    def test_exhausted_loop_blocks_certify_but_archives_report(self) -> None:
        report = build_convergence_runner().run(params={"converge_on_iteration": 99})
        self.assertEqual(report.overall_outcome, Outcome.FAIL)
        self.assertEqual(report.results["converge_loop"].outcome, Outcome.FAIL)
        self.assertEqual(report.results["converge_loop"].data["count"], 3)
        self.assertEqual(report.results["certify_result"].outcome, Outcome.SKIPPED)
        self.assertEqual(report.results["archive_report"].outcome, Outcome.PASS)


if __name__ == "__main__":
    unittest.main()
