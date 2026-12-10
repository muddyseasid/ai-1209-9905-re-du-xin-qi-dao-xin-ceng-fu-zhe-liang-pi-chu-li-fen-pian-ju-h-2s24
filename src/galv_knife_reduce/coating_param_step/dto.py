"""Data transfer objects for air-knife lip-gap and pressure micro-batch updates."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


class StalePolicyVersionError(RuntimeError):
    """Raised when a micro-batch or commit targets a mismatched policy version."""


@dataclass(frozen=True)
class ZoneParamOffset:
    """Current controlled air-knife actuator offsets for a single strip zone."""

    zone_idx: int
    pressure_offset_kpa: float
    gap_offset_mm: float
    last_clipped_grad: float
    step_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "zone_idx": self.zone_idx,
            "pressure_offset_kpa": self.pressure_offset_kpa,
            "gap_offset_mm": self.gap_offset_mm,
            "last_clipped_grad": self.last_clipped_grad,
            "step_count": self.step_count,
        }


@dataclass(frozen=True)
class CoatingParamState:
    """Snapshot of parameter offsets and active policy version isolation status."""

    policy_version: int
    total_committed_steps: int
    pending_micro_batches: int
    pending_sample_count: int
    isolation_resets: int
    zone_offsets: dict[int, ZoneParamOffset]

    def to_dict(self) -> dict[str, Any]:
        return {
            "policy_version": self.policy_version,
            "total_committed_steps": self.total_committed_steps,
            "pending_micro_batches": self.pending_micro_batches,
            "pending_sample_count": self.pending_sample_count,
            "isolation_resets": self.isolation_resets,
            "zone_offsets": {str(z): off.to_dict() for z, off in sorted(self.zone_offsets.items())},
        }


@dataclass(frozen=True)
class ParamStepResult:
    """Result emitted when accumulated micro-batch gradients are committed."""

    policy_version: int
    committed_samples: int
    applied_micro_batches: int
    max_abs_clipped_grad: float
    zone_offsets: dict[int, ZoneParamOffset]

    def to_dict(self) -> dict[str, Any]:
        return {
            "policy_version": self.policy_version,
            "committed_samples": self.committed_samples,
            "applied_micro_batches": self.applied_micro_batches,
            "max_abs_clipped_grad": self.max_abs_clipped_grad,
            "zone_offsets": {str(z): off.to_dict() for z, off in sorted(self.zone_offsets.items())},
        }
