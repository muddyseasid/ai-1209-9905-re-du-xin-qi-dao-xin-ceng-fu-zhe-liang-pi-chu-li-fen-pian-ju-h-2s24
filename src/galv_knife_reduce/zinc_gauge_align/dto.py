"""Data transfer objects for shifted-center zinc coating and air-knife gauge alignment."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class GaugeAlignConfig:
    """Policy-driven baseline offsets and numerical guards for gauge alignment."""

    policy_version: int = 1
    target_gsm: float = 120.0
    baseline_offset_gsm: float = 120.0
    pressure_nominal_kpa: float = 34.0
    gap_nominal_mm: float = 1.15
    zero_var_eps: float = 1e-12


@dataclass(frozen=True)
class AlignedGaugePoint:
    """Centered and standardized coating gauge observation for downstream reduction."""

    coil_id: str
    zone_idx: int
    ts_ms: int
    shard_id: str
    coating_gsm: float
    coating_residual_gsm: float
    coating_zscore: float
    pressure_residual_kpa: float
    gap_residual_mm: float
    dross_logit: float
    policy_version: int

    def canonical_key(self) -> tuple[str, int, int]:
        return (self.coil_id, self.zone_idx, self.ts_ms)

    def to_dict(self) -> dict[str, Any]:
        return {
            "coil_id": self.coil_id,
            "zone_idx": self.zone_idx,
            "ts_ms": self.ts_ms,
            "shard_id": self.shard_id,
            "coating_gsm": self.coating_gsm,
            "coating_residual_gsm": self.coating_residual_gsm,
            "coating_zscore": self.coating_zscore,
            "pressure_residual_kpa": self.pressure_residual_kpa,
            "gap_residual_mm": self.gap_residual_mm,
            "dross_logit": self.dross_logit,
            "policy_version": self.policy_version,
        }


@dataclass(frozen=True)
class ZoneAlignmentSummary:
    """Per-zone shifted-center alignment statistics with empty and zero-variance guards."""

    zone_idx: int
    count: int
    anchor_gsm: float
    mean_gsm: float
    variance_gsm: float
    std_gsm: float
    mean_pressure_kpa: float
    empty_zone: bool
    zero_variance_guarded: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "zone_idx": self.zone_idx,
            "count": self.count,
            "anchor_gsm": self.anchor_gsm,
            "mean_gsm": self.mean_gsm,
            "variance_gsm": self.variance_gsm,
            "std_gsm": self.std_gsm,
            "mean_pressure_kpa": self.mean_pressure_kpa,
            "empty_zone": self.empty_zone,
            "zero_variance_guarded": self.zero_variance_guarded,
        }


@dataclass(frozen=True)
class GaugeAlignResult:
    """Full alignment output containing aligned points and per-zone summaries."""

    policy_version: int
    points: tuple[AlignedGaugePoint, ...]
    zone_summaries: dict[int, ZoneAlignmentSummary]
    skipped_inactive_count: int
