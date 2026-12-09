"""Public contracts for inspection-coverage-gated rule release (送检放行).

The release coordinator separates two concurrent streams:

* **formal inspection submissions** (正式送检批) -> persisted in the WAL formal ledger and
  used as the only coverage evidence that may gate a rule release;
* **new-rule trial calculations** (新规试算) -> pure, read-only batch-invariant ranking
  previews that never write coverage or commit records.

A staged mixing-ban rule stays off the serving board until every required *in-use grade*
(or the configured coverage quorum) has formal inspection evidence under the target rule
version.  After release the replacement board and mix alerts are regenerated under the new
rule, and unsettled old-rule batches are fenced (late arrival / resubmission rejected).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Optional, Sequence, Tuple

from grease_sub_rank.grease_rule_wal.contracts import (
    DEFAULT_COUNTED_INSPECTION_STATUSES,
    FormalInspectionBatchRecord,
    InUseGradeRecord,
    OpenBatchRecord,
    ReleaseAlertRecord,
    ReleasePlanRecord,
    StaleRuleBatchError,
)

# Friendly short aliases for the persisted ledger records used by the coordinator.
InUseGrade = InUseGradeRecord
FormalInspectionBatch = FormalInspectionBatchRecord
InspectionBatch = FormalInspectionBatchRecord
ReleaseAlert = ReleaseAlertRecord
ReleasePlanRow = ReleasePlanRecord

__all__ = [
    "ReleaseError",
    "ReleaseNotFoundError",
    "CoverageNotReadyError",
    "StaleRuleBatchError",
    "ReleasePolicy",
    "GradeCoverage",
    "CoverageReport",
    "ReleasePlan",
    "MixAlert",
    "BoardEntry",
    "ReleaseBoard",
    "TrialReport",
    "BudgetMetrics",
    "ReleaseOutcome",
    "ReleaseReplayCase",
    "ReleaseReplaySummary",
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
    "DEFAULT_COUNTED_INSPECTION_STATUSES",
    "DEFAULT_RELEASE_ID_PREFIX",
]

DEFAULT_RELEASE_ID_PREFIX: str = "REL"


class ReleaseError(RuntimeError):
    """Base class for inspection-release orchestration failures."""


class ReleaseNotFoundError(ReleaseError, KeyError):
    """Raised when a requested release plan does not exist in the ledger."""


class CoverageNotReadyError(ReleaseError):
    """Raised when a release is requested before in-use grade coverage is satisfied."""

    def __init__(self, release_id: str, report: "CoverageReport") -> None:
        self.release_id = release_id
        self.report = report
        missing = ",".join(report.missing_grade_ids) or "-"
        super().__init__(
            f"Release {release_id} coverage not ready: {len(report.covered_grade_ids)}/"
            f"{len(report.required_grade_ids)} grades covered, missing=[{missing}]"
        )


@dataclass(frozen=True)
class ReleasePolicy:
    """Coverage policy deciding when a staged rule may be released.

    - ``min_coverage_ratio``: minimum fraction of required in-use grades covered (1.0 = all).
    - ``min_batches_per_grade``: minimum counted formal inspection batches per covered grade.
    - ``count_statuses``: inspection statuses that count as valid coverage evidence.
    - ``auto_release``: release as soon as coverage is satisfied after a formal intake.
    """

    min_coverage_ratio: float = 1.0
    min_batches_per_grade: int = 1
    count_statuses: Tuple[str, ...] = DEFAULT_COUNTED_INSPECTION_STATUSES
    auto_release: bool = True

    def to_dict(self) -> Dict[str, Any]:
        return {
            "min_coverage_ratio": float(self.min_coverage_ratio),
            "min_batches_per_grade": int(self.min_batches_per_grade),
            "count_statuses": list(self.count_statuses),
            "auto_release": bool(self.auto_release),
        }

    @classmethod
    def from_dict(cls, data: Optional[MappingLike]) -> "ReleasePolicy":
        if not data:
            return cls()
        statuses = data.get("count_statuses")
        return cls(
            min_coverage_ratio=float(data.get("min_coverage_ratio", 1.0)),
            min_batches_per_grade=int(data.get("min_batches_per_grade", 1)),
            count_statuses=tuple(statuses) if statuses else DEFAULT_COUNTED_INSPECTION_STATUSES,
            auto_release=bool(data.get("auto_release", True)),
        )


# Structural alias to avoid importing Mapping at runtime in annotations heavily.
MappingLike = Any


@dataclass(frozen=True)
class GradeCoverage:
    """Coverage state of one in-use grade under the release target rule."""

    grade_id: str
    grade_name: str
    target_thickener: str
    inspection_count: int
    covered: bool
    latest_batch_id: str = ""
    latest_status: str = ""


@dataclass(frozen=True)
class CoverageReport:
    """Order-independent coverage summary driving the release decision."""

    release_id: str
    target_version_id: int
    required_grade_ids: Tuple[str, ...]
    covered_grade_ids: Tuple[str, ...]
    missing_grade_ids: Tuple[str, ...]
    coverage_ratio: float
    ready: bool
    grades: Tuple[GradeCoverage, ...]


@dataclass(frozen=True)
class ReleasePlan:
    """Public projection of a release plan plus its live coverage report."""

    release_id: str
    rule_version_id: int
    rule_tag: str
    status: str
    policy: ReleasePolicy
    required_grade_ids: Tuple[str, ...]
    coverage: CoverageReport
    auto_release: bool
    reason: str
    created_at: str
    updated_at: str
    released_at: Optional[str] = None


@dataclass(frozen=True)
class MixAlert:
    """A mixing-ban alert attached to a release and rule version."""

    alert_id: str
    release_id: str
    rule_version_id: int
    severity: str
    alert_code: str
    query_id: str
    grade_id: str
    target_thickener: str
    candidate_thickener: str
    candidate_id: str
    message: str
    is_new_ban: bool
    status: str = "OPEN"


@dataclass(frozen=True)
class BoardEntry:
    """One row of the replacement board (替代榜) under a rule version."""

    query_id: str
    rank: int
    candidate_id: str
    nlgi_shard: str
    thickener_type: str
    score: float
    grade_id: str = ""


@dataclass(frozen=True)
class ReleaseBoard:
    """Materialized replacement board and alert set for a released/new rule."""

    release_id: str
    rule_version_id: int
    serving_version_id: int
    generated_at: str
    entries: Tuple[BoardEntry, ...]
    top_substitutes: Dict[str, Tuple[Dict[str, Any], ...]] = field(default_factory=dict)
    alerts: Tuple[MixAlert, ...] = ()
    banned_count: int = 0
    new_ban_count: int = 0


@dataclass(frozen=True)
class TrialReport:
    """Result of a read-only new-rule trial with split-batch/shuffle vs whole-order parity."""

    release_id: Optional[str]
    rule_version_id: int
    serving_version_id: int
    item_count: int
    batch_size: int
    shuffle_seed: int
    batch_invariant: bool
    parity_passed: bool
    max_feature_delta: float
    max_weight_delta: float
    max_loss_delta: float
    ranking_exact_match: bool
    ban_set_exact_match: bool
    active_count: int
    banned_count: int
    new_ban_count: int
    top_substitutes: Dict[str, Tuple[Dict[str, Any], ...]]
    alerts: Tuple[MixAlert, ...]
    elapsed_ms: float
    peak_memory_kib: float
    baseline_elapsed_ms: Optional[float] = None
    baseline_peak_memory_kib: Optional[float] = None
    time_ratio: Optional[float] = None
    memory_ratio: Optional[float] = None
    within_time_budget: Optional[bool] = None
    within_memory_budget: Optional[bool] = None
    budget_multiplier: float = 2.0


@dataclass(frozen=True)
class BudgetMetrics:
    """Trial-vs-production time/memory budget measurements (must stay within 2x)."""

    items: int
    batch_size: int
    baseline_elapsed_ms: float
    trial_elapsed_ms: float
    time_ratio: float
    baseline_peak_memory_kib: float
    trial_peak_memory_kib: float
    memory_ratio: float
    within_time_budget: bool
    within_memory_budget: bool
    batch_invariant: bool
    max_feature_delta: float
    max_weight_delta: float


@dataclass(frozen=True)
class ReleaseOutcome:
    """Result of the coverage-gated activation of a staged rule version."""

    release_id: str
    previous_version: int
    active_version: int
    status: str
    coverage: CoverageReport
    fenced_batch_ids: Tuple[str, ...]
    alerts_published: int
    board_generated: bool
    released_at: Optional[str]
    reason: str
    already_released: bool = False


@dataclass(frozen=True)
class ReleaseReplayCase:
    """One scenario result in the release replay suite."""

    scenario: str
    passed: bool
    detail: str


@dataclass(frozen=True)
class ReleaseReplaySummary:
    """Aggregated release-workflow replay results."""

    seed: int
    all_passed: bool
    cases: Tuple[ReleaseReplayCase, ...]
