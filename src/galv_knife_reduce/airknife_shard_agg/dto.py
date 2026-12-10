"""Data transfer objects for compensated deterministic air-knife shard reduction."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class ZoneShardAccumulator:
    """Compact O(1) compensated shifted-center accumulator for one strip zone."""

    zone_idx: int
    count: int
    anchor_gsm: float
    sum_dx_gsm: float
    comp_dx_gsm: float
    m2_gsm: float
    comp_m2_gsm: float
    anchor_pressure: float
    sum_dx_pressure: float
    comp_dx_pressure: float
    sum_gap_residual: float
    comp_gap_residual: float
    min_key: tuple[str, int, int] | None = None
    max_key: tuple[str, int, int] | None = None

    @property
    def mean_gsm(self) -> float:
        if self.count == 0:
            return 0.0
        return self.anchor_gsm + (self.sum_dx_gsm + self.comp_dx_gsm) / self.count

    @property
    def variance_gsm(self) -> float:
        if self.count == 0:
            return 0.0
        return max(0.0, (self.m2_gsm + self.comp_m2_gsm) / self.count)

    @property
    def mean_pressure_kpa(self) -> float:
        if self.count == 0:
            return 0.0
        return self.anchor_pressure + (self.sum_dx_pressure + self.comp_dx_pressure) / self.count

    @property
    def mean_gap_residual_mm(self) -> float:
        if self.count == 0:
            return 0.0
        return (self.sum_gap_residual + self.comp_gap_residual) / self.count

    def to_snapshot(self) -> ZoneMetricSnapshot:
        return ZoneMetricSnapshot(
            zone_idx=self.zone_idx,
            count=self.count,
            mean_gsm=self.mean_gsm,
            variance_gsm=self.variance_gsm,
            mean_pressure_kpa=self.mean_pressure_kpa,
            mean_gap_residual_mm=self.mean_gap_residual_mm,
        )


@dataclass(frozen=True)
class ZoneMetricSnapshot:
    """Readable summary metrics for a single aggregated air-knife zone."""

    zone_idx: int
    count: int
    mean_gsm: float
    variance_gsm: float
    mean_pressure_kpa: float
    mean_gap_residual_mm: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "zone_idx": self.zone_idx,
            "count": self.count,
            "mean_gsm": self.mean_gsm,
            "variance_gsm": self.variance_gsm,
            "mean_pressure_kpa": self.mean_pressure_kpa,
            "mean_gap_residual_mm": self.mean_gap_residual_mm,
        }


@dataclass(frozen=True)
class ShardAggregateBatch:
    """Aggregated multi-zone shard state ready for merging or persistence."""

    shard_id: str
    policy_version: int
    total_active_count: int
    zone_states: dict[int, ZoneShardAccumulator]
    digest: str

    def snapshots(self) -> dict[int, ZoneMetricSnapshot]:
        return {z_idx: acc.to_snapshot() for z_idx, acc in sorted(self.zone_states.items())}

    def to_dict(self) -> dict[str, Any]:
        return {
            "shard_id": self.shard_id,
            "policy_version": self.policy_version,
            "total_active_count": self.total_active_count,
            "digest": self.digest,
            "zones": {str(z): snap.to_dict() for z, snap in self.snapshots().items()},
        }
