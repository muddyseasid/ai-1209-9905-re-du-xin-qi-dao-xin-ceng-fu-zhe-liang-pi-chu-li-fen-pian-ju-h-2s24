"""Data transfer objects for compensated deterministic air-knife shard reduction."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


def _key_to_state(key: tuple[str, int, int] | None) -> list[Any] | None:
    return None if key is None else [key[0], int(key[1]), int(key[2])]


def _key_from_state(value: Any) -> tuple[str, int, int] | None:
    if value is None:
        return None
    return (str(value[0]), int(value[1]), int(value[2]))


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

    def to_state_dict(self) -> dict[str, Any]:
        """Serialize every compensated accumulator scalar for exact restart rehydration."""
        return {
            "zone_idx": self.zone_idx,
            "count": self.count,
            "anchor_gsm": self.anchor_gsm,
            "sum_dx_gsm": self.sum_dx_gsm,
            "comp_dx_gsm": self.comp_dx_gsm,
            "m2_gsm": self.m2_gsm,
            "comp_m2_gsm": self.comp_m2_gsm,
            "anchor_pressure": self.anchor_pressure,
            "sum_dx_pressure": self.sum_dx_pressure,
            "comp_dx_pressure": self.comp_dx_pressure,
            "sum_gap_residual": self.sum_gap_residual,
            "comp_gap_residual": self.comp_gap_residual,
            "min_key": _key_to_state(self.min_key),
            "max_key": _key_to_state(self.max_key),
        }

    @classmethod
    def from_state_dict(cls, data: dict[str, Any]) -> ZoneShardAccumulator:
        """Restore a full compensated accumulator previously written by ``to_state_dict``."""
        return cls(
            zone_idx=int(data["zone_idx"]),
            count=int(data["count"]),
            anchor_gsm=float(data["anchor_gsm"]),
            sum_dx_gsm=float(data["sum_dx_gsm"]),
            comp_dx_gsm=float(data["comp_dx_gsm"]),
            m2_gsm=float(data["m2_gsm"]),
            comp_m2_gsm=float(data["comp_m2_gsm"]),
            anchor_pressure=float(data["anchor_pressure"]),
            sum_dx_pressure=float(data["sum_dx_pressure"]),
            comp_dx_pressure=float(data["comp_dx_pressure"]),
            sum_gap_residual=float(data["sum_gap_residual"]),
            comp_gap_residual=float(data["comp_gap_residual"]),
            min_key=_key_from_state(data.get("min_key")),
            max_key=_key_from_state(data.get("max_key")),
        )

    @classmethod
    def from_snapshot_dict(cls, zone_idx: int, data: dict[str, Any]) -> ZoneShardAccumulator:
        """Best-effort restore from the public snapshot format (pre-upgrade payloads)."""
        count = int(data.get("count", 0))
        mean_gsm = float(data.get("mean_gsm", 0.0))
        variance = max(0.0, float(data.get("variance_gsm", 0.0)))
        mean_pressure = float(data.get("mean_pressure_kpa", 0.0))
        mean_gap = float(data.get("mean_gap_residual_mm", 0.0))
        return cls(
            zone_idx=int(zone_idx),
            count=count,
            anchor_gsm=mean_gsm,
            sum_dx_gsm=0.0,
            comp_dx_gsm=0.0,
            m2_gsm=variance * count,
            comp_m2_gsm=0.0,
            anchor_pressure=mean_pressure,
            sum_dx_pressure=0.0,
            comp_dx_pressure=0.0,
            sum_gap_residual=mean_gap * count,
            comp_gap_residual=0.0,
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

    def to_state_dict(self) -> dict[str, Any]:
        """Serialize the complete deterministic reducer state (not just readable metrics)."""
        return {
            "shard_id": self.shard_id,
            "policy_version": self.policy_version,
            "total_active_count": self.total_active_count,
            "digest": self.digest,
            "zone_states": {str(z): acc.to_state_dict() for z, acc in sorted(self.zone_states.items())},
        }

    @classmethod
    def from_state_dict(cls, data: dict[str, Any]) -> ShardAggregateBatch:
        """Restore a batch persisted with :meth:`to_state_dict`."""
        zones: dict[int, ZoneShardAccumulator] = {}
        raw_zones = data.get("zone_states")
        if isinstance(raw_zones, dict) and raw_zones:
            for z_key, acc_data in raw_zones.items():
                acc = ZoneShardAccumulator.from_state_dict(acc_data)
                zones[int(z_key)] = acc
        else:
            for z_key, snap in (data.get("zones") or {}).items():
                zones[int(z_key)] = ZoneShardAccumulator.from_snapshot_dict(int(z_key), snap)
        total = int(data.get("total_active_count", sum(a.count for a in zones.values())))
        return cls(
            shard_id=str(data.get("shard_id", "restored")),
            policy_version=int(data.get("policy_version", 1)),
            total_active_count=total,
            zone_states=zones,
            digest=str(data.get("digest", "")),
        )

    @classmethod
    def from_payload_json(cls, payload_json: str) -> ShardAggregateBatch:
        """Restore a batch from the coordinator's persisted shard payload envelope.

        Supports the upgraded ``shard_state`` envelope, the legacy ``shard`` snapshot
        envelope written by earlier versions, and a bare state/snapshot document.
        """
        import json

        envelope = json.loads(payload_json)
        if not isinstance(envelope, dict):
            raise ValueError("shard payload must be a JSON object")
        if isinstance(envelope.get("shard_state"), dict):
            return cls.from_state_dict(envelope["shard_state"])
        if isinstance(envelope.get("shard"), dict):
            return cls.from_state_dict(envelope["shard"])
        return cls.from_state_dict(envelope)
