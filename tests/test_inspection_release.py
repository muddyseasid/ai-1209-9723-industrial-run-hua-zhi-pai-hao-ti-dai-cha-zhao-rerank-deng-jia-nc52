"""Tests for inspection-coverage-gated rule release (送检放行) and new-rule trial.

Covers the scenario contract:
- release waits for formal inspection coverage of in-use grades (not the whole catalog);
- new-rule trials are read-only and batch-invariant for thousand-item large-offset data;
- time/peak-memory stay within 2x of the production-shaped baseline;
- after release the replacement board and alerts follow the new mixing ban;
- unsettled old-rule batches are rejected on late arrival and resubmission;
- HTTP endpoints, concurrency, persistence, aliases, and CLI commands.
"""

from __future__ import annotations

import contextlib
import io
import json
import tempfile
import threading
import unittest
from dataclasses import asdict
from pathlib import Path

from grease_sub_rank.grease_rule_wal import (
    DEFAULT_THICKENER_BANS,
    RuleLedgerStore,
    StaleRuleBatchError,
    VersionConflictError,
)
from grease_sub_rank.http_api import GreaseServiceContext
from grease_sub_rank.inspection_release import (
    InspectionReleaseCoordinator,
    ReleaseCoordinator,
    CoverageNotReadyError,
    build_large_offset_catalog,
    compute_trial,
    large_offset_rule,
    measure_trial_budget,
    run_release_replay_suite,
)
from grease_sub_rank.inspection_release.service import execute_trial_pass
from grease_sub_rank.lube_query_batch import build_synthetic_grease_catalog


def strict_v2_matrix() -> dict:
    """A stricter mixing-ban matrix that newly forbids lithium<->calcium-sulfonate/aluminum."""
    matrix = {k: tuple(v) for k, v in DEFAULT_THICKENER_BANS.items()}
    for target in ("lithium_simple", "lithium_complex"):
        matrix[target] = tuple(sorted(set(matrix.get(target, ())) | {"calcium_sulfonate", "aluminum_complex"}))
    matrix["calcium_sulfonate"] = tuple(sorted(set(matrix.get("calcium_sulfonate", ())) | {"lithium_simple", "lithium_complex"}))
    matrix["aluminum_complex"] = tuple(sorted(set(matrix.get("aluminum_complex", ())) | {"lithium_simple", "lithium_complex"}))
    return matrix


def grade_specs() -> list[dict]:
    return [
        {"grade_id": "G-LC2", "grade_name": "在用复合锂基脂", "nlgi_shard": "NLGI-2",
         "target_thickener": "lithium_complex", "critical": True},
        {"grade_id": "G-PU2", "grade_name": "在用聚脲脂", "nlgi_shard": "NLGI-2",
         "target_thickener": "polyurea"},
        {"grade_id": "G-CS1", "grade_name": "在用磺酸钙脂", "nlgi_shard": "NLGI-1",
         "target_thickener": "calcium_sulfonate"},
    ]


class TestReleaseCoverageGate(unittest.TestCase):
    def setUp(self) -> None:
        self.store = RuleLedgerStore(":memory:")
        self.coord = InspectionReleaseCoordinator(self.store)
        self.v1 = self.store.get_active_rule()
        self.v2 = self.store.stage_rule_version("mix-ban-strict-v2", expected_version=1,
                                               thickener_ban_matrix=strict_v2_matrix())
        self.plan = self.coord.open_release(
            release_id="REL-T1", rule_version_id=self.v2.version_id,
            in_use_grades=grade_specs(), min_coverage_ratio=1.0, auto_release=True,
        )

    def tearDown(self) -> None:
        self.coord.close()

    def test_staged_rule_keeps_old_version_serving_until_coverage(self) -> None:
        self.assertEqual(self.plan.status, "PENDING")
        self.assertEqual(self.store.get_active_rule().version_id, self.v1.version_id)
        self.assertEqual(len(self.plan.required_grade_ids), 3)
        self.assertEqual(self.plan.coverage.covered_grade_ids, ())

    def test_manual_release_blocked_before_coverage(self) -> None:
        with self.assertRaises(CoverageNotReadyError):
            self.coord.release("REL-T1")
        # force is an explicit emergency override but does not change the gate default path
        outcome = self.coord.release("REL-T1", force=True)
        self.assertEqual(outcome.active_version, self.v2.version_id)
        self.assertEqual(self.store.get_active_rule().version_id, self.v2.version_id)

    def test_partial_coverage_and_non_in_use_grade_do_not_release(self) -> None:
        self.coord.submit_formal_inspection(grade_id="G-LC2", inspection_batch_id="INS-1")
        plan = self.coord.get_release("REL-T1")
        self.assertEqual(plan.status, "PENDING")
        self.assertEqual(plan.coverage.covered_grade_ids, ("G-LC2",))
        self.assertAlmostEqual(plan.coverage.coverage_ratio, 1 / 3, places=3)

        # A formal batch for a grade outside the required in-use scope is recorded but irrelevant.
        self.coord.submit_formal_inspection(grade_id="G-CATALOG-OTHER", inspection_batch_id="INS-X")
        plan = self.coord.get_release("REL-T1")
        self.assertNotIn("G-CATALOG-OTHER", plan.required_grade_ids)
        self.assertEqual(plan.coverage.covered_grade_ids, ("G-LC2",))
        self.assertEqual(self.store.get_active_rule().version_id, self.v1.version_id)

        # Duplicate inspection batch id is idempotent and does not double count.
        rec = self.coord.submit_formal_inspection(grade_id="G-LC2", inspection_batch_id="INS-1")
        self.assertTrue(rec.replayed)
        g_lc = next(g for g in plan.coverage.grades if g.grade_id == "G-LC2")
        self.assertEqual(g_lc.inspection_count, 1)

    def test_all_in_use_grades_auto_release_on_last_formal_batch(self) -> None:
        self.coord.submit_formal_inspection(grade_id="G-LC2", inspection_batch_id="INS-1")
        self.coord.submit_formal_inspection(grade_id="G-PU2", inspection_batch_id="INS-2", status="TESTED")
        self.assertEqual(self.coord.get_release("REL-T1").status, "PENDING")
        outcome = self.coord.submit_formal_inspection(grade_id="G-CS1", inspection_batch_id="INS-3",
                                                      status="ACCEPTED", sample_count=6)
        self.assertFalse(outcome.replayed)
        plan = self.coord.get_release("REL-T1")
        self.assertEqual(plan.status, "RELEASED")
        self.assertEqual(plan.coverage.coverage_ratio, 1.0)
        self.assertEqual(self.store.get_active_rule().version_id, self.v2.version_id)
        events = self.store._conn.execute(
            "SELECT event_type, COUNT(*) FROM policy_events WHERE to_version=? GROUP BY event_type",
            (self.v2.version_id,),
        ).fetchall()
        event_map = {r[0]: r[1] for r in events}
        self.assertEqual(event_map.get("RELEASE"), 1)
        self.assertEqual(event_map.get("STAGE"), 1)

    def test_quorum_ratio_releases_without_waiting_for_every_grade(self) -> None:
        store = RuleLedgerStore(":memory:")
        coord = ReleaseCoordinator(store)  # alias class must be the same coordinator
        try:
            v2 = store.stage_rule_version("quorum-v2", expected_version=1)
            grades = [{"grade_id": f"Q-G{i}", "target_thickener": "polyurea"} for i in range(4)]
            plan = coord.open_release(release_id="REL-Q", rule_version_id=v2.version_id,
                                       in_use_grades=grades, min_coverage_ratio=0.5, auto_release=True)
            self.assertEqual(plan.status, "PENDING")
            coord.submit_formal_inspection(grade_id="Q-G0", inspection_batch_id="Q-1")
            self.assertEqual(coord.get_release("REL-Q").status, "PENDING")
            coord.submit_formal_inspection(grade_id="Q-G1", inspection_batch_id="Q-2")
            released = coord.get_release("REL-Q")
            self.assertEqual(released.status, "RELEASED")
            self.assertEqual(store.get_active_rule().version_id, v2.version_id)
        finally:
            coord.close()

    def test_release_persists_across_reopen(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "release.db"
            s1 = RuleLedgerStore(db)
            c1 = InspectionReleaseCoordinator(s1)
            try:
                v2 = s1.stage_rule_version("persist-v2", expected_version=1)
                c1.open_release(release_id="REL-P", rule_version_id=v2.version_id,
                                in_use_grades=[{"grade_id": "PG1", "target_thickener": "polyurea"}],
                                auto_release=False)
                c1.submit_formal_inspection(grade_id="PG1", inspection_batch_id="P-INS-1")
                self.assertEqual(c1.get_release("REL-P").status, "READY")
            finally:
                c1.close()
            s2 = RuleLedgerStore(db)
            c2 = InspectionReleaseCoordinator(s2)
            try:
                plan = c2.get_release("REL-P")
                self.assertEqual(plan.rule_version_id, v2.version_id)
                self.assertEqual(plan.status, "READY")
                self.assertEqual(plan.coverage.covered_grade_ids, ("PG1",))
                batches = s2.list_inspection_batches(release_id="REL-P")
                self.assertEqual([b.inspection_batch_id for b in batches], ["P-INS-1"])
            finally:
                c2.close()


class TestTrialParityAndBudget(unittest.TestCase):
    def test_trial_is_read_only_and_matches_whole_order_small(self) -> None:
        store = RuleLedgerStore(":memory:")
        coord = InspectionReleaseCoordinator(store)
        try:
            v2 = store.stage_rule_version("trial-v2", expected_version=1,
                                         thickener_ban_matrix=strict_v2_matrix())
            coord.open_release(release_id="REL-T", rule_version_id=v2.version_id,
                               in_use_grades=[{"grade_id": "G1"}], auto_release=False)
            catalog = build_synthetic_grease_catalog(60, seed=7, batch_id="trial-cat")
            before = len(store.list_inspection_batches())
            report = coord.run_trial(items=catalog, release_id="REL-T", micro_batch_size=7, seed=9)
            after = len(store.list_inspection_batches())
            self.assertEqual(before, after, "trial must not write formal inspection ledger")
            self.assertTrue(report.batch_invariant)
            self.assertTrue(report.ranking_exact_match)
            self.assertTrue(report.ban_set_exact_match)
            self.assertLessEqual(report.max_weight_delta, v2.parity_tol)
            self.assertGreater(report.banned_count, 0)
        finally:
            coord.close()

    def test_thousand_large_offset_shuffled_batches_match_literal_whole(self) -> None:
        store = RuleLedgerStore(":memory:")
        try:
            v1 = store.get_active_rule()
            big_items = build_large_offset_catalog(1000, seed=42)
            big_rule = large_offset_rule(v1)

            report = compute_trial(big_items, big_rule, micro_batch_size=50, seed=42)
            self.assertTrue(report.batch_invariant, msg=(report.max_feature_delta, report.max_weight_delta))
            self.assertTrue(report.ranking_exact_match)
            self.assertTrue(report.ban_set_exact_match)
            self.assertEqual(report.item_count, 1000)
            self.assertLessEqual(report.max_feature_delta, big_rule.parity_tol)
            self.assertLessEqual(report.max_weight_delta, big_rule.parity_tol)

            # Literal monolithic whole-order execution must also agree with the shuffled chunks.
            shuf = execute_trial_pass(big_items, big_rule, batch_id="big-shuf", cutoff_ts=1760000000,
                                       mode="shuffled", micro_batch_size=50, seed=42)
            whole = execute_trial_pass(big_items, big_rule, batch_id="big-whole", cutoff_ts=1760000000,
                                       mode="whole", whole_chunk_size=None)
            self.assertEqual(
                {q: tuple(r.candidate_id for r in rs) for q, rs in shuf.step.top_substitutes.items()},
                {q: tuple(r.candidate_id for r in rs) for q, rs in whole.step.top_substitutes.items()},
            )
            self.assertAlmostEqual(shuf.step.avg_loss, whole.step.avg_loss, places=12)
            self.assertEqual(shuf.merged.active_count, whole.merged.active_count)
        finally:
            store.close()

    def test_trial_time_and_memory_within_two_x_budget(self) -> None:
        store = RuleLedgerStore(":memory:")
        try:
            rule = large_offset_rule(store.get_active_rule())
            items = build_large_offset_catalog(1000, seed=123)
            report, budget = measure_trial_budget(items, rule, baseline_rule=rule, batch_size=50, seed=42)
            self.assertTrue(report.batch_invariant)
            self.assertLessEqual(budget.time_ratio, 2.0, msg=f"time ratio {budget.time_ratio}")
            self.assertLessEqual(budget.memory_ratio, 2.0, msg=f"memory ratio {budget.memory_ratio}")
            self.assertTrue(budget.within_time_budget)
            self.assertTrue(budget.within_memory_budget)
            self.assertGreater(budget.trial_elapsed_ms, 0.0)
            self.assertGreater(budget.trial_peak_memory_kib, 0.0)
        finally:
            store.close()


class TestBoardAlertsAndStaleFencing(unittest.TestCase):
    def _released_context(self, item_count: int = 120, seed: int = 5) -> tuple:
        store = RuleLedgerStore(":memory:")
        journal = None
        coord = InspectionReleaseCoordinator(store)
        v2 = store.stage_rule_version("board-v2", expected_version=1,
                                      thickener_ban_matrix=strict_v2_matrix())
        coord.open_release(release_id="REL-B", rule_version_id=v2.version_id,
                           in_use_grades=grade_specs(), auto_release=True)
        catalog = build_synthetic_grease_catalog(item_count, seed=seed, batch_id="board-cat")
        # An unsettled v1 batch exists before the coverage-triggered release.
        coord.register_open_batch("OLD-OPEN-1", "ck-old-open-1", rule_version_id=1)
        # A batch already committed under v1 stays idempotently replayable after the switch.
        store.commit_batch_idempotent("ck-settled", "OLD-SETTLED", 1, "COMMITTED", 4, 2.0, "hash")
        coord.submit_formal_inspection(grade_id="G-LC2", inspection_batch_id="B-1")
        coord.submit_formal_inspection(grade_id="G-PU2", inspection_batch_id="B-2")
        coord.submit_formal_inspection(grade_id="G-CS1", inspection_batch_id="B-3")
        board = coord.build_board("REL-B", catalog, micro_batch_size=7, seed=seed)
        return store, coord, board, catalog

    def test_board_and_alerts_follow_new_rule_and_ban_leak_is_impossible(self) -> None:
        store, coord, board, catalog = self._released_context()
        try:
            self.assertEqual(store.get_active_rule().version_id, 2)
            self.assertGreater(board.new_ban_count, 0, "expanded matrix must introduce new alerts")
            self.assertGreater(board.banned_count, 0)
            persisted = store.list_release_alerts("REL-B")
            self.assertEqual(len(persisted), len(board.alerts))
            alerted_pairs = {(a.query_id, a.candidate_id) for a in board.alerts}
            for ranked in board.top_substitutes.values():
                for entry in ranked:
                    self.assertNotIn((entry["query_id"], entry["candidate_id"]), alerted_pairs)
            # Every alert is tagged with the new rule version and a deterministic id.
            self.assertTrue(all(a.rule_version_id == 2 for a in board.alerts))
            self.assertEqual(len({a.alert_id for a in board.alerts}), len(board.alerts))
        finally:
            coord.close()

    def test_trial_then_coverage_auto_release_materializes_board_from_preview(self) -> None:
        coord = InspectionReleaseCoordinator(":memory:")
        try:
            store = coord.store
            v2 = store.stage_rule_version("auto-board-v2", expected_version=1,
                                          thickener_ban_matrix=strict_v2_matrix())
            coord.open_release(release_id="REL-AUTO", rule_version_id=v2.version_id,
                                in_use_grades=[{"grade_id": "G1", "target_thickener": "lithium_complex"}],
                                auto_release=True)
            cat = build_synthetic_grease_catalog(40, seed=31, batch_id="auto-board-cat")
            preview = coord.run_trial(items=cat, release_id="REL-AUTO", micro_batch_size=5, seed=31)
            self.assertTrue(preview.batch_invariant)
            # Last formal inspection triggers coverage -> auto release -> board rebuilt from preview.
            coord.submit_formal_inspection(grade_id="G1", inspection_batch_id="AUTO-1")
            plan = coord.get_release("REL-AUTO")
            self.assertEqual(plan.status, "RELEASED")
            board = coord.get_board("REL-AUTO")
            self.assertIsNotNone(board)
            self.assertGreater(len(store.list_release_alerts("REL-AUTO")), 0)
        finally:
            coord.close()

    def test_late_and_resubmitted_old_open_batch_are_rejected(self) -> None:
        store, coord, _board, _catalog = self._released_context()
        try:
            self.assertIn("OLD-OPEN-1", store.list_fenced_open_batches())
            # Late arrival claiming the old rule version.
            with self.assertRaises(StaleRuleBatchError) as ctx:
                coord.guard_old_rule_batch(batch_id="OLD-LATE", rule_version_id=1)
            self.assertIsInstance(ctx.exception, VersionConflictError)  # HTTP maps to 409
            # Resubmission of the same fenced open batch (same batch_id / commit key).
            with self.assertRaises(StaleRuleBatchError):
                coord.register_open_batch("OLD-OPEN-1", "ck-old-open-1", rule_version_id=1)
            with self.assertRaises(StaleRuleBatchError):
                store.commit_batch_idempotent("ck-new-key", "OLD-OPEN-1", 1, "COMMITTED", 1, 1.0, "h")
            # A settled v1 commit (committed before the switch in the helper) replays idempotently.
            r2 = store.commit_batch_idempotent("ck-settled", "OLD-SETTLED", 1, "COMMITTED", 4, 2.0, "hash")
            r3 = store.commit_batch_idempotent("ck-settled", "OLD-SETTLED", 1, "COMMITTED", 4, 2.0, "hash")
            self.assertTrue(r2.replayed)
            self.assertTrue(r3.replayed)
        finally:
            coord.close()

    def test_http_batch_endpoint_returns_409_for_old_and_fenced_batches(self) -> None:
        ctx = GreaseServiceContext(":memory:")
        try:
            ctx.store.publish_rule_version("immediate-v2", expected_version=1)
            cat = build_synthetic_grease_catalog(12, seed=3, batch_id="http-stale")
            payload = {
                "batch_id": "HTTP-OLD", "commit_key": "ck-http-old", "expected_version": 1,
                "cutoff_ts": 1760000000, "micro_batch_size": 5,
                "items": [asdict(c) for c in cat],
            }
            status, body = ctx.handle_request("POST", "/api/v1/grease/batches", json.dumps(payload).encode())
            self.assertEqual(status, 409)
            self.assertEqual(body["error"], "version_conflict")

            # Fenced open batch resubmitted without an explicit version tag.
            ctx.releases.register_open_batch("FENCED-B", "ck-fenced", rule_version_id=2)
            ctx.store.publish_rule_version("immediate-v3", expected_version=2)
            payload2 = {
                "batch_id": "FENCED-B", "commit_key": "ck-fenced",
                "cutoff_ts": 1760000000, "micro_batch_size": 5,
                "items": [asdict(c) for c in cat],
            }
            status2, body2 = ctx.handle_request("POST", "/api/v1/grease/batches", json.dumps(payload2).encode())
            self.assertEqual(status2, 409)
            self.assertIn("拒收", body2["detail"])
        finally:
            ctx.close()


class TestHttpReleaseApi(unittest.TestCase):
    def test_full_release_flow_over_direct_dispatch(self) -> None:
        ctx = GreaseServiceContext(":memory:")
        try:
            body = json.dumps({
                "release_id": "REL-API",
                "new_rule": {"rule_tag": "api-mix-v2", "thickener_ban_matrix": strict_v2_matrix()},
                "in_use_grades": grade_specs(),
                "auto_release": True,
            }).encode()
            status, payload = ctx.handle_request("POST", "/api/v1/grease/releases", body)
            self.assertEqual(status, 200, payload)
            self.assertEqual(payload["release"]["status"], "PENDING")
            target = payload["release"]["rule_version_id"]
            self.assertEqual(ctx.store.get_active_rule().version_id, 1)

            cat = build_synthetic_grease_catalog(48, seed=11, batch_id="api-trial")
            trial_body = json.dumps({
                "items": [asdict(c) for c in cat], "micro_batch_size": 6, "budget": False,
            }).encode()
            status, payload = ctx.handle_request("POST", "/api/v1/grease/releases/REL-API/trial", trial_body)
            self.assertEqual(status, 200, payload)
            self.assertTrue(payload["trial"]["batch_invariant"])

            for gid, iid in [("G-LC2", "A-1"), ("G-PU2", "A-2"), ("G-CS1", "A-3")]:
                ib = json.dumps({"grade_id": gid, "inspection_batch_id": iid}).encode()
                status, payload = ctx.handle_request(
                    "POST", "/api/v1/grease/releases/REL-API/inspections", ib
                )
                self.assertEqual(status, 200, payload)
            status, payload = ctx.handle_request("GET", "/api/v1/grease/releases/REL-API")
            self.assertEqual(status, 200)
            self.assertEqual(payload["release"]["status"], "RELEASED")

            board_body = json.dumps({"items": [asdict(c) for c in cat], "micro_batch_size": 6}).encode()
            status, payload = ctx.handle_request("POST", "/api/v1/grease/releases/REL-API/board", board_body)
            self.assertEqual(status, 200, payload)
            self.assertGreater(payload["board"]["new_ban_count"], 0)

            status, payload = ctx.handle_request("GET", "/api/v1/grease/releases/REL-API/board")
            self.assertEqual(status, 200)
            self.assertIsNotNone(payload["board"])

            status, payload = ctx.handle_request("GET", "/api/v1/grease/alerts?release_id=REL-API")
            self.assertEqual(status, 200)
            self.assertGreater(payload["count"], 0)

            status, payload = ctx.handle_request("GET", "/api/v1/grease/in-use-grades")
            self.assertEqual(status, 200)
            self.assertEqual(len(payload["grades"]), 3)

            status, payload = ctx.handle_request("GET", "/api/v1/grease/state")
            self.assertEqual(status, 200)
            self.assertEqual(payload["release_gate"]["status"], "RELEASED")
            self.assertEqual(payload["release_gate"]["target_version_id"], target)

            status, payload = ctx.handle_request("GET", "/api/v1/grease/releases/NOPE")
            self.assertEqual(status, 404)
            self.assertEqual(payload["error"], "release_not_found")
        finally:
            ctx.close()

    def test_unknown_release_returns_404_envelope(self) -> None:
        ctx = GreaseServiceContext(":memory:")
        try:
            status, payload = ctx.handle_request("GET", "/api/v1/grease/releases/missing")
            self.assertEqual(status, 404)
            self.assertIn("error", payload)
        finally:
            ctx.close()

    def test_release_validation_errors_are_400(self) -> None:
        ctx = GreaseServiceContext(":memory:")
        try:
            ctx.handle_request(
                "POST", "/api/v1/grease/releases",
                json.dumps({"release_id": "REL-V", "in_use_grades": [{"grade_id": "G1"}]}).encode(),
            )
            status, payload = ctx.handle_request(
                "POST", "/api/v1/grease/releases/REL-V/inspections", b'{"grade_id": ""}'
            )
            self.assertEqual(status, 400)
            self.assertEqual(payload["error"], "validation_error")
            status, _ = ctx.handle_request("POST", "/api/v1/grease/releases", b"not-json")
            self.assertEqual(status, 400)
        finally:
            ctx.close()


class TestConcurrencyAndAliasesAndCli(unittest.TestCase):
    def test_concurrent_inspections_and_trials(self) -> None:
        coord = InspectionReleaseCoordinator(":memory:")
        try:
            store = coord.store
            v2 = store.stage_rule_version("conc-v2", expected_version=1)
            grades = [{"grade_id": f"C-G{i}", "target_thickener": "polyurea"} for i in range(6)]
            coord.open_release(release_id="REL-C", rule_version_id=v2.version_id,
                                in_use_grades=grades, auto_release=True)
            cat = build_synthetic_grease_catalog(48, seed=21, batch_id="conc-cat")
            errors: list[Exception] = []

            def inspect(i: int) -> None:
                try:
                    coord.submit_formal_inspection(grade_id=f"C-G{i}", inspection_batch_id=f"C-{i}")
                except Exception as exc:  # pragma: no cover - collected for assertion
                    errors.append(exc)

            def trial(i: int) -> None:
                try:
                    rep = coord.run_trial(items=cat, release_id="REL-C", micro_batch_size=6,
                                           seed=i, measure_memory=False)
                    self.assertTrue(rep.batch_invariant)
                except Exception as exc:  # pragma: no cover
                    errors.append(exc)

            threads = [threading.Thread(target=inspect, args=(i,)) for i in range(6)]
            threads += [threading.Thread(target=trial, args=(i,)) for i in range(3)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=60)
            self.assertEqual(errors, [])
            plan = coord.get_release("REL-C")
            self.assertEqual(plan.status, "RELEASED")
            events = store._conn.execute(
                "SELECT COUNT(*) FROM policy_events WHERE event_type='RELEASE' AND to_version=?",
                (v2.version_id,),
            ).fetchone()[0]
            self.assertEqual(events, 1)
        finally:
            coord.close()

    def test_alias_packages_resolve_to_same_implementation(self) -> None:
        import grease_sub_rank.rule_release_gate as alias1
        import grease_sub_rank.release_coordinator as alias2
        self.assertIs(alias1.InspectionReleaseCoordinator, InspectionReleaseCoordinator)
        self.assertIs(alias2.ReleaseCoordinator, ReleaseCoordinator)
        self.assertTrue(hasattr(alias1, "run_release_trial"))
        from grease_sub_rank.rule_release_gate.service import InspectionReleaseCoordinator as A
        from grease_sub_rank.release_coordinator.contracts import TrialReport as TR
        self.assertIs(A, InspectionReleaseCoordinator)
        self.assertTrue(TR.__name__ == "TrialReport")

    def test_cli_release_replay_and_trial_commands(self) -> None:
        from grease_sub_rank.cli import main as cli_main

        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_main(["release-replay", "--seed", "3"])
        self.assertEqual(rc, 0, msg=buf.getvalue()[-2000:])
        summary = json.loads(buf.getvalue())
        self.assertTrue(summary["all_passed"])
        self.assertGreaterEqual(len(summary["cases"]), 10)

        buf2 = io.StringIO()
        with contextlib.redirect_stdout(buf2):
            rc2 = cli_main(["release-trial", "--items", "120", "--batch-size", "20", "--seed", "5",
                            "--no-large-offset"])
        self.assertEqual(rc2, 0, msg=buf2.getvalue()[-2000:])
        out = json.loads(buf2.getvalue())
        self.assertTrue(out["budget"]["within_time_budget"])
        self.assertTrue(out["budget"]["within_memory_budget"])
        self.assertTrue(out["budget"]["batch_invariant"])


if __name__ == "__main__":
    unittest.main()
