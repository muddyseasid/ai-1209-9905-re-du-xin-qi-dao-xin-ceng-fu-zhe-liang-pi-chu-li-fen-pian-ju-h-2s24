"""Compensated double-precision shard aggregator with canonical merge ordering."""

from __future__ import annotations

import hashlib
import math
from typing import Sequence

from ..strip_coil_intake.dto import CoilGaugeFrame
from ..zinc_gauge_align.dto import AlignedGaugePoint
from .dto import ShardAggregateBatch, ZoneShardAccumulator


class AirKnifeShardAggregator:
    """Order-invariant, split-invariant multi-zone coating shard reducer."""

    @staticmethod
    def _two_sum(a: float, b: float) -> tuple[float, float]:
        s = a + b
        bb = s - a
        return (s, (a - (s - bb)) + (b - bb))

    @classmethod
    def _comp_add(cls, total: float, comp: float, value: float) -> tuple[float, float]:
        s, err = cls._two_sum(total, value)
        return (s, comp + err)

    @staticmethod
    def empty_accumulator(zone_idx: int) -> ZoneShardAccumulator:
        return ZoneShardAccumulator(
            zone_idx, 0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, None, None
        )

    def add_point(
        self,
        acc: ZoneShardAccumulator,
        key: tuple[str, int, int],
        coating_gsm: float,
        air_pressure_kpa: float,
        gap_residual_mm: float,
    ) -> ZoneShardAccumulator:
        """Fold a single valid observation into a zone accumulator via shifted two-sum."""
        single = ZoneShardAccumulator(
            acc.zone_idx, 1, coating_gsm, 0.0, 0.0, 0.0, 0.0,
            air_pressure_kpa, 0.0, 0.0, gap_residual_mm, 0.0, key, key,
        )
        return single if acc.count == 0 else self.merge_zone_states(acc, single)

    def merge_zone_states(
        self,
        left: ZoneShardAccumulator,
        right: ZoneShardAccumulator,
    ) -> ZoneShardAccumulator:
        """Merge two zone accumulators in canonical key order with shifted-anchor moments."""
        if left.zone_idx != right.zone_idx:
            raise ValueError(f"zone mismatch: {left.zone_idx} != {right.zone_idx}")
        if left.count == 0:
            return right
        if right.count == 0:
            return left

        if right.min_key is not None and (left.min_key is None or right.min_key < left.min_key):
            a, b = right, left
        else:
            a, b = left, right

        n_a, n_b = a.count, b.count
        n_total = n_a + n_b

        anchor_shift_gsm = b.anchor_gsm - a.anchor_gsm
        b_shifted_sum_gsm = (b.sum_dx_gsm + b.comp_dx_gsm) + (n_b * anchor_shift_gsm)
        sum_dx_gsm, comp_dx_gsm = self._comp_add(a.sum_dx_gsm, a.comp_dx_gsm, b_shifted_sum_gsm)

        mean_a_dx = (a.sum_dx_gsm + a.comp_dx_gsm) / n_a
        mean_b_dx = (b.sum_dx_gsm + b.comp_dx_gsm) / n_b
        delta_gsm = anchor_shift_gsm + (mean_b_dx - mean_a_dx)
        cross_term = delta_gsm * delta_gsm * ((n_a * n_b) / n_total)

        m2_sum, m2_comp = self._comp_add(a.m2_gsm, a.comp_m2_gsm, b.m2_gsm + b.comp_m2_gsm)
        m2_sum, m2_comp = self._comp_add(m2_sum, m2_comp, cross_term)

        b_shifted_p = (b.sum_dx_pressure + b.comp_dx_pressure) + n_b * (b.anchor_pressure - a.anchor_pressure)
        sum_dx_p, comp_dx_p = self._comp_add(a.sum_dx_pressure, a.comp_dx_pressure, b_shifted_p)
        sum_gap, comp_gap = self._comp_add(
            a.sum_gap_residual, a.comp_gap_residual, b.sum_gap_residual + b.comp_gap_residual
        )

        max_k = (
            (a.max_key if a.max_key >= b.max_key else b.max_key)
            if (a.max_key is not None and b.max_key is not None)
            else (a.max_key or b.max_key)
        )
        return ZoneShardAccumulator(
            a.zone_idx, n_total, a.anchor_gsm, sum_dx_gsm, comp_dx_gsm, m2_sum, m2_comp,
            a.anchor_pressure, sum_dx_p, comp_dx_p, sum_gap, comp_gap, a.min_key, max_k,
        )

    def retract_zone_state(
        self,
        total: ZoneShardAccumulator,
        retracted: ZoneShardAccumulator,
    ) -> ZoneShardAccumulator:
        """Remove a previously merged shard's exact contribution from a zone accumulator."""
        if total.zone_idx != retracted.zone_idx:
            raise ValueError("zone mismatch during retraction")
        if retracted.count == 0:
            return total
        if retracted.count > total.count:
            raise ValueError("cannot retract more observations than accumulated")
        if retracted.count == total.count:
            return self.empty_accumulator(total.zone_idx)

        n_tot, n_ret = total.count, retracted.count
        n_rem = n_tot - n_ret
        ret_sum_in_tot = (retracted.sum_dx_gsm + retracted.comp_dx_gsm) + n_ret * (
            retracted.anchor_gsm - total.anchor_gsm
        )
        rem_sum_gsm, rem_comp_gsm = self._comp_add(total.sum_dx_gsm, total.comp_dx_gsm, -ret_sum_in_tot)

        delta = (ret_sum_in_tot / n_ret) - ((rem_sum_gsm + rem_comp_gsm) / n_rem)
        cross_term = delta * delta * ((n_rem * n_ret) / n_tot)
        rem_m2, rem_m2_comp = self._comp_add(total.m2_gsm, total.comp_m2_gsm, -(retracted.m2_gsm + retracted.comp_m2_gsm))
        rem_m2, rem_m2_comp = self._comp_add(rem_m2, rem_m2_comp, -cross_term)
        if rem_m2 + rem_m2_comp < 0.0:
            rem_m2, rem_m2_comp = 0.0, 0.0

        ret_p_in_tot = (retracted.sum_dx_pressure + retracted.comp_dx_pressure) + n_ret * (
            retracted.anchor_pressure - total.anchor_pressure
        )
        rem_p, rem_p_comp = self._comp_add(total.sum_dx_pressure, total.comp_dx_pressure, -ret_p_in_tot)
        rem_gap, rem_gap_comp = self._comp_add(
            total.sum_gap_residual, total.comp_gap_residual, -(retracted.sum_gap_residual + retracted.comp_gap_residual)
        )
        return ZoneShardAccumulator(
            total.zone_idx, n_rem, total.anchor_gsm, rem_sum_gsm, rem_comp_gsm, rem_m2, rem_m2_comp,
            total.anchor_pressure, rem_p, rem_p_comp, rem_gap, rem_gap_comp, total.min_key, total.max_key,
        )

    def reduce_frames(
        self,
        frames: Sequence[CoilGaugeFrame],
        shard_id: str = "shard-0",
        policy_version: int = 1,
        gap_nominal_mm: float = 1.15,
    ) -> ShardAggregateBatch:
        """Deterministically reduce raw gauge frames after masking and canonical sorting."""
        active = sorted(
            (
                f for f in frames
                if f.mask_valid and not f.is_padding and not f.is_weld_seam
                and math.isfinite(f.coating_gsm) and math.isfinite(f.air_pressure_kpa) and math.isfinite(f.lip_gap_mm)
            ),
            key=lambda item: item.canonical_key(),
        )
        zones: dict[int, ZoneShardAccumulator] = {}
        for frame in active:
            acc = zones.get(frame.zone_idx) or self.empty_accumulator(frame.zone_idx)
            zones[frame.zone_idx] = self.add_point(
                acc, frame.canonical_key(), frame.coating_gsm, frame.air_pressure_kpa, frame.lip_gap_mm - gap_nominal_mm
            )
        return self._build_batch(shard_id, policy_version, zones)

    def reduce_aligned_points(
        self,
        points: Sequence[AlignedGaugePoint],
        shard_id: str = "shard-0",
        policy_version: int = 1,
        pressure_nominal_kpa: float = 34.0,
    ) -> ShardAggregateBatch:
        """Deterministically reduce aligned gauge points in canonical (coil, zone, ts) order."""
        zones: dict[int, ZoneShardAccumulator] = {}
        for pt in sorted(points, key=lambda item: item.canonical_key()):
            acc = zones.get(pt.zone_idx) or self.empty_accumulator(pt.zone_idx)
            zones[pt.zone_idx] = self.add_point(
                acc, pt.canonical_key(), pt.coating_gsm, pressure_nominal_kpa + pt.pressure_residual_kpa, pt.gap_residual_mm
            )
        return self._build_batch(shard_id, policy_version, zones)

    def merge_batches(
        self,
        batches: Sequence[ShardAggregateBatch],
        merged_shard_id: str = "merged",
        policy_version: int | None = None,
    ) -> ShardAggregateBatch:
        """Merge multiple shard batches in canonical zone-key order."""
        merged_zones: dict[int, ZoneShardAccumulator] = {}
        resolved_ver = policy_version if policy_version is not None else (batches[0].policy_version if batches else 1)
        for batch in batches:
            if policy_version is not None and batch.policy_version != policy_version:
                raise ValueError(f"policy version mismatch in shard merge: {batch.policy_version} != {policy_version}")
            for z_idx, acc in batch.zone_states.items():
                if acc.count > 0:
                    merged_zones[z_idx] = acc if z_idx not in merged_zones else self.merge_zone_states(merged_zones[z_idx], acc)
        return self._build_batch(merged_shard_id, resolved_ver, merged_zones)

    def retract_batch(
        self,
        total_batch: ShardAggregateBatch,
        retracted_batch: ShardAggregateBatch,
        merged_shard_id: str = "after-retract",
    ) -> ShardAggregateBatch:
        """Retract a committed shard batch from a merged aggregate state."""
        updated = dict(total_batch.zone_states)
        for z_idx, ret_acc in retracted_batch.zone_states.items():
            if z_idx in updated:
                rem = self.retract_zone_state(updated[z_idx], ret_acc)
                if rem.count == 0:
                    del updated[z_idx]
                else:
                    updated[z_idx] = rem
        return self._build_batch(merged_shard_id, total_batch.policy_version, updated)

    @staticmethod
    def _build_batch(
        shard_id: str,
        policy_version: int,
        zones: dict[int, ZoneShardAccumulator],
    ) -> ShardAggregateBatch:
        ordered_zones = {z: zones[z] for z in sorted(zones.keys()) if zones[z].count > 0}
        total_active = sum(acc.count for acc in ordered_zones.values())
        hasher = hashlib.sha256()
        hasher.update(f"pv={policy_version};n={total_active};".encode("utf-8"))
        for z_idx, acc in ordered_zones.items():
            hasher.update(
                f"{z_idx}:{acc.count}:{acc.mean_gsm:.11f}:{acc.variance_gsm:.11f}:"
                f"{acc.mean_pressure_kpa:.11f}:{acc.mean_gap_residual_mm:.11f}|".encode("utf-8")
            )
        return ShardAggregateBatch(shard_id, policy_version, total_active, ordered_zones, hasher.hexdigest()[:24])
