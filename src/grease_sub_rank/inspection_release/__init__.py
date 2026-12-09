"""Inspection-coverage-gated grease rule release (送检放行) public facade.

The package implements the scenario where a new thickener mixing-ban rule is staged and its
release is gated on formal inspection coverage of the grades currently in service, while
read-only new-rule trials run concurrently and the formal ledger records only formal
inspection batches.
"""

from __future__ import annotations

from grease_sub_rank.inspection_release.contracts import (
    DEFAULT_COUNTED_INSPECTION_STATUSES,
    DEFAULT_RELEASE_ID_PREFIX,
    BudgetMetrics,
    CoverageNotReadyError,
    CoverageReport,
    FormalInspectionBatch,
    FormalInspectionBatchRecord,
    GradeCoverage,
    InUseGrade,
    InUseGradeRecord,
    InspectionBatch,
    MixAlert,
    OpenBatchRecord,
    ReleaseAlert,
    ReleaseAlertRecord,
    ReleaseBoard,
    ReleaseError,
    ReleaseNotFoundError,
    ReleaseOutcome,
    ReleasePlan,
    ReleasePlanRecord,
    ReleasePlanRow,
    ReleasePolicy,
    ReleaseReplayCase,
    ReleaseReplaySummary,
    StaleRuleBatchError,
    TrialReport,
    BoardEntry,
)
from grease_sub_rank.inspection_release.service import (
    BUDGET_MULTIPLIER,
    LARGE_OFFSET_MAGNITUDE,
    InspectionReleaseCoordinator,
    BoardEntry as BoardEntryService,
    build_large_offset_catalog,
    build_mix_alerts,
    board_to_payload,
    compute_trial,
    execute_trial_pass,
    large_offset_rule,
    measure_trial_budget,
    release_outcome_to_payload,
    release_plan_to_payload,
    run_release_benchmark,
    run_release_budget,
    run_release_demo_workflow,
    run_release_replay_suite,
    run_release_trial,
    trial_report_to_payload,
    alert_to_payload,
)

# --- Common alternative names for the orchestrator (surface stability) --------
ReleaseCoordinator = InspectionReleaseCoordinator
RuleReleaseCoordinator = InspectionReleaseCoordinator
InspectionRelease = InspectionReleaseCoordinator
InspectionReleaseService = InspectionReleaseCoordinator
ReleaseGateService = InspectionReleaseCoordinator
ReleaseManager = InspectionReleaseCoordinator
InspectionReleaseGate = InspectionReleaseCoordinator
ReleaseGate = InspectionReleaseCoordinator

# --- Verb aliases for the trial / intake / decision entry points --------------
run_new_rule_trial = run_release_trial
run_trial_calculation = run_release_trial
trial_calculation = run_release_trial
calculate_new_rule_trial = compute_trial
verify_trial_batch_invariance = compute_trial
run_inspection_release_benchmark = run_release_benchmark
run_release_workflow = run_release_demo_workflow
run_inspection_release_replay = run_release_replay_suite

__all__ = [
    # contracts / types
    "DEFAULT_COUNTED_INSPECTION_STATUSES",
    "DEFAULT_RELEASE_ID_PREFIX",
    "BUDGET_MULTIPLIER",
    "LARGE_OFFSET_MAGNITUDE",
    "BudgetMetrics",
    "CoverageNotReadyError",
    "CoverageReport",
    "GradeCoverage",
    "MixAlert",
    "ReleaseBoard",
    "ReleaseError",
    "ReleaseNotFoundError",
    "ReleaseOutcome",
    "ReleasePlan",
    "ReleasePolicy",
    "ReleaseReplayCase",
    "ReleaseReplaySummary",
    "StaleRuleBatchError",
    "TrialReport",
    "BoardEntry",
    "InUseGrade",
    "InUseGradeRecord",
    "FormalInspectionBatch",
    "FormalInspectionBatchRecord",
    "InspectionBatch",
    "OpenBatchRecord",
    "ReleaseAlert",
    "ReleaseAlertRecord",
    "ReleasePlanRow",
    "ReleasePlanRecord",
    # main coordinator and aliases
    "InspectionReleaseCoordinator",
    "InspectionRelease",
    "ReleaseCoordinator",
    "RuleReleaseCoordinator",
    "InspectionReleaseService",
    "ReleaseGateService",
    "ReleaseManager",
    "InspectionReleaseGate",
    "ReleaseGate",
    # functions
    "build_large_offset_catalog",
    "build_mix_alerts",
    "board_to_payload",
    "compute_trial",
    "execute_trial_pass",
    "large_offset_rule",
    "measure_trial_budget",
    "run_release_budget",
    "release_outcome_to_payload",
    "release_plan_to_payload",
    "run_release_benchmark",
    "run_release_demo_workflow",
    "run_release_replay_suite",
    "run_release_trial",
    "trial_report_to_payload",
    "alert_to_payload",
    "run_new_rule_trial",
    "run_trial_calculation",
    "trial_calculation",
    "calculate_new_rule_trial",
    "verify_trial_batch_invariance",
    "run_inspection_release_benchmark",
    "run_release_workflow",
    "run_inspection_release_replay",
]
