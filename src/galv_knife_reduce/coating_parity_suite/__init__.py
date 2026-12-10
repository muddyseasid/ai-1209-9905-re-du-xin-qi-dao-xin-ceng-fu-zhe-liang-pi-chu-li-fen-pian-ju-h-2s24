"""Coating parity verification, fault replay, and O(N) benchmark subpackage public facade."""

from .dto import (
    BenchmarkReport,
    FaultReplayReport,
    ParityRegimeDelta,
    ParityReport,
)
from .facade import CoatingParitySuite

__all__ = [
    "BenchmarkReport",
    "CoatingParitySuite",
    "FaultReplayReport",
    "ParityRegimeDelta",
    "ParityReport",
]
