"""Alias facade for rule-version inspection-gated release (canonical: inspection_release)."""

from __future__ import annotations

from grease_sub_rank.inspection_release import *  # noqa: F401,F403
from grease_sub_rank.inspection_release import (  # noqa: F401
    InspectionReleaseCoordinator,
    RuleReleaseCoordinator,
)

__all__ = [name for name in dir() if not name.startswith("_")]
