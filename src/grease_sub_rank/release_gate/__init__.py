"""Alias facade for the inspection-coverage release gate (canonical: inspection_release)."""

from __future__ import annotations

from grease_sub_rank.inspection_release import *  # noqa: F401,F403
from grease_sub_rank.inspection_release import (  # noqa: F401
    InspectionReleaseCoordinator,
    ReleaseGate,
    ReleaseCoordinator,
)

__all__ = [name for name in dir() if not name.startswith("_")]
