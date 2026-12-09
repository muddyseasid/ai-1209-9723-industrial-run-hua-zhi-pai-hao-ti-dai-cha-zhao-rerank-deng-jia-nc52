"""Public contracts for SQLite WAL rule versioning, checkpoints, and rollback."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Optional, Tuple


class VersionConflictError(RuntimeError):
    """Raised when optimistic rule version locking fails during write or commit."""


class StaleRuleBatchError(VersionConflictError):
    """Raised when an unsettled old-rule batch arrives late or is resubmitted after a switch.

    It is a subclass of :class:`VersionConflictError` so the HTTP layer maps it to ``409``.
    """


class RuleNotFoundError(KeyError):
    """Raised when a requested grease rule version does not exist in the ledger."""


DEFAULT_FEATURE_OFFSETS: Dict[str, float] = {
    "dropping_point_c": 220.0, "base_oil_visc_40c": 220.0,
    "base_oil_visc_100c": 24.0, "nlgi_grade": 1.5,
    "four_ball_weld_n": 2500.0, "worked_penetration_dmm": 270.0,
    "operating_temp_max_c": 150.0, "copper_corrosion_score": 1.5,
}

DEFAULT_FEATURE_SCALES: Dict[str, float] = {
    "dropping_point_c": 45.0, "base_oil_visc_40c": 120.0,
    "base_oil_visc_100c": 14.0, "nlgi_grade": 1.5,
    "four_ball_weld_n": 700.0, "worked_penetration_dmm": 40.0,
    "operating_temp_max_c": 35.0, "copper_corrosion_score": 0.5,
}

DEFAULT_THICKENER_BANS: Dict[str, Tuple[str, ...]] = {
    "lithium_simple": ("bentone_clay", "sodium_base", "ptfe_fluorinated"),
    "lithium_complex": ("bentone_clay", "sodium_base", "ptfe_fluorinated"),
    "polyurea": ("bentone_clay", "calcium_sulfonate", "sodium_base", "aluminum_complex"),
    "calcium_sulfonate": ("bentone_clay", "polyurea", "sodium_base", "ptfe_fluorinated"),
    "bentone_clay": ("lithium_simple", "lithium_complex", "polyurea", "calcium_sulfonate", "aluminum_complex", "sodium_base"),
    "aluminum_complex": ("bentone_clay", "polyurea", "sodium_base", "ptfe_fluorinated"),
    "ptfe_fluorinated": ("lithium_simple", "lithium_complex", "calcium_sulfonate", "aluminum_complex", "sodium_base"),
    "sodium_base": ("lithium_simple", "lithium_complex", "polyurea", "calcium_sulfonate", "bentone_clay", "aluminum_complex", "ptfe_fluorinated"),
}


@dataclass(frozen=True)
class RuleSnapshot:
    """Immutable rule version snapshot governing scaling, mixing bans, and stepper."""

    version_id: int
    rule_tag: str
    feature_offsets: Dict[str, float]
    feature_scales: Dict[str, float]
    thickener_ban_matrix: Dict[str, Tuple[str, ...]]
    decay_rate: float
    clip_norm: float
    parity_tol: float
    is_active: bool
    created_at: str


@dataclass(frozen=True)
class CheckpointSnapshot:
    """Persisted optimization checkpoint bound to a specific rule version."""

    snapshot_id: int
    version_id: int
    step_index: int
    weights: Tuple[float, ...]
    momentum: Tuple[float, ...]
    accum_loss: float
    checksum: str
    is_valid: bool
    created_at: str


@dataclass(frozen=True)
class CommitReceipt:
    """Idempotent batch commit receipt recorded in the WAL ledger."""

    commit_key: str
    batch_id: str
    version_id: int
    status: str
    item_count: int
    weight_sum: float
    checkpoint_hash: str
    replayed: bool
    created_at: str


@dataclass(frozen=True)
class RollbackOutcome:
    """Result of rolling back the active rule version and freezing stale state."""

    previous_version: int
    active_version: int
    invalidated_checkpoints: int
    frozen_batches: Tuple[str, ...]
    reason: str


# ---------------------------------------------------------------------------
# Inspection-gated release ledger records (送检放行台账)
# ---------------------------------------------------------------------------

# Lifecycle statuses for release plans.
RELEASE_PENDING = "PENDING"
RELEASE_READY = "READY"
RELEASE_RELEASED = "RELEASED"
RELEASE_CANCELLED = "CANCELLED"

# Formal inspection batch statuses that count as coverage evidence.
INSPECTION_RECEIVED = "RECEIVED"
INSPECTION_TESTED = "TESTED"
INSPECTION_ACCEPTED = "ACCEPTED"
INSPECTION_REJECTED = "REJECTED"
DEFAULT_COUNTED_INSPECTION_STATUSES: Tuple[str, ...] = (
    INSPECTION_RECEIVED,
    INSPECTION_TESTED,
    INSPECTION_ACCEPTED,
)

# Open rule-batch settlement states.
OPEN_BATCH_OPEN = "OPEN"
OPEN_BATCH_SETTLED = "SETTLED"
OPEN_BATCH_STALE_RELEASE = "STALE_AFTER_RELEASE"
OPEN_BATCH_STALE_ROLLBACK = "STALE_AFTER_ROLLBACK"
OPEN_BATCH_REJECTED = "REJECTED"
FENCED_OPEN_BATCH_STATUSES: Tuple[str, ...] = (
    OPEN_BATCH_STALE_RELEASE,
    OPEN_BATCH_STALE_ROLLBACK,
    OPEN_BATCH_REJECTED,
)


@dataclass(frozen=True)
class InUseGradeRecord:
    """A grease grade currently in service whose inspection coverage gates release."""

    grade_id: str
    grade_name: str
    nlgi_shard: str
    target_thickener: str
    critical: bool
    registered_at: str
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class FormalInspectionBatchRecord:
    """One formal inspection submission (正式送检批) recorded in the formal ledger."""

    inspection_batch_id: str
    grade_id: str
    release_id: str
    rule_version_id: int
    status: str
    sample_count: int
    inspector: str
    result: Dict[str, Any]
    submitted_at: str
    received_at: str
    replayed: bool = False


@dataclass(frozen=True)
class ReleasePlanRecord:
    """Persistent inspection-coverage-gated rule release plan."""

    release_id: str
    rule_version_id: int
    policy_json: str
    required_grade_ids: Tuple[str, ...]
    covered_grade_ids: Tuple[str, ...]
    coverage_ratio: float
    status: str
    auto_release: bool
    reason: str
    board_json: str
    created_at: str
    updated_at: str
    released_at: Optional[str] = None


@dataclass(frozen=True)
class ReleaseAlertRecord:
    """Persisted mixing-ban alert materialized for a released (or previewed) rule."""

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
    status: str
    created_at: str


@dataclass(frozen=True)
class OpenBatchRecord:
    """Tracked unsettled rule batch that must be fenced when the rule version switches."""

    batch_id: str
    commit_key: str
    rule_version_id: int
    status: str
    opened_at: str
    closed_at: Optional[str]
    detail: str


@dataclass(frozen=True)
class ActivateVersionOutcome:
    """Result of activating a staged rule version (forward release) and fencing old open batches."""

    previous_version: int
    active_version: int
    fenced_batch_ids: Tuple[str, ...]
    event_type: str
    reason: str
