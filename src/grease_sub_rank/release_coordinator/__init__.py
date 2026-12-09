"""Alias facade for the inspection release coordinator (alternative package name)."""

from __future__ import annotations

from grease_sub_rank.inspection_release import *  # noqa: F401,F403
from grease_sub_rank.inspection_release import (  # noqa: F401
    InspectionReleaseCoordinator,
    ReleaseCoordinator,
    RuleReleaseCoordinator,
)

__all__ = [name for name in dir() if not name.startswith("_")]
