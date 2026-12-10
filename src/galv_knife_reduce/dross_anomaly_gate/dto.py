"""Data transfer objects for zinc dross edge over-coating scoring and quarantine."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class DrossVerdict(str, Enum):
    """Disposition for a steel coil after edge over-coating and dross screening."""

    CLEAN = "clean"
    QUARANTINED = "quarantined"
    NO_ACTIVE_DATA = "no_active_data"


@dataclass(frozen=True)
class CoilDrossAssessment:
    """Per-coil zinc dross risk score and isolation verdict."""

    coil_id: str
    policy_version: int
    active_frame_count: int
    masked_frame_count: int
    max_zone_zscore: float
    weighted_dross_excess_gsm: float
    peak_attention_weight: float
    verdict: DrossVerdict
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "coil_id": self.coil_id,
            "policy_version": self.policy_version,
            "active_frame_count": self.active_frame_count,
            "masked_frame_count": self.masked_frame_count,
            "max_zone_zscore": self.max_zone_zscore,
            "weighted_dross_excess_gsm": self.weighted_dross_excess_gsm,
            "peak_attention_weight": self.peak_attention_weight,
            "verdict": self.verdict.value,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class DrossGateReport:
    """Batch-level summary of coil screening, stable weights, and quarantined coils."""

    policy_version: int
    dross_z_threshold: float
    total_coils: int
    quarantined_coils: tuple[str, ...]
    clean_coils: tuple[str, ...]
    assessments: dict[str, CoilDrossAssessment]

    def to_dict(self) -> dict[str, Any]:
        return {
            "policy_version": self.policy_version,
            "dross_z_threshold": self.dross_z_threshold,
            "total_coils": self.total_coils,
            "quarantined_coils": list(self.quarantined_coils),
            "clean_coils": list(self.clean_coils),
            "assessments": {cid: item.to_dict() for cid, item in sorted(self.assessments.items())},
        }
