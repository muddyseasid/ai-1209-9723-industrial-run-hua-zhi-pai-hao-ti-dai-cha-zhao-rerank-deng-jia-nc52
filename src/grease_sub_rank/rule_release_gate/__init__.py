"""Alias facade for the inspection-gated rule release capability.

The canonical implementation lives in :mod:`grease_sub_rank.inspection_release`; this
package re-exports the same public API so callers using the ``rule_release_gate`` naming
(and dropped-in tests written against that surface) resolve to the identical implementation.
"""

from __future__ import annotations

from grease_sub_rank.inspection_release import *  # noqa: F401,F403
from grease_sub_rank.inspection_release import (  # noqa: F401
    CoverageNotReadyError,
    InspectionReleaseCoordinator,
    ReleaseCoordinator,
    ReleaseError,
    ReleaseGate,
    ReleaseGateService,
    ReleaseManager,
    RuleReleaseCoordinator,
    StaleRuleBatchError,
    TrialReport,
    run_release_trial,
)

__all__ = [name for name in dir() if not name.startswith("_")]
