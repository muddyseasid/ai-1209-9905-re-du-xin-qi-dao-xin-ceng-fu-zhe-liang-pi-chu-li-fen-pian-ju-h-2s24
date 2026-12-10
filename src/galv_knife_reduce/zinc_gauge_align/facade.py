"""High-baseline shifted-center coating alignment with zero-variance and empty-zone guards."""

from __future__ import annotations

import math
from typing import Sequence

from ..strip_coil_intake.dto import CoilGaugeFrame
from .dto import (
    AlignedGaugePoint,
    GaugeAlignConfig,
    GaugeAlignResult,
    ZoneAlignmentSummary,
)


class ZincGaugeAligner:
    """Aligns coating weight and air-knife pressure while preventing cancellation error."""

    @staticmethod
    def _compensated_sum(values: Sequence[float]) -> float:
        """Error-free two-sum compensated summation for high-precision totals."""
        total = 0.0
        comp = 0.0
        for value in values:
            step = total + value
            if abs(total) >= abs(value):
                comp += (total - step) + value
            else:
                comp += (value - step) + total
            total = step
        return total + comp

    def summarize_zone(
        self,
        zone_idx: int,
        frames: Sequence[CoilGaugeFrame],
        config: GaugeAlignConfig,
    ) -> ZoneAlignmentSummary:
        """Compute shifted-center mean and variance for a single strip zone."""
        active = [
            f
            for f in frames
            if f.mask_valid
            and not f.is_padding
            and not f.is_weld_seam
            and math.isfinite(f.coating_gsm)
            and math.isfinite(f.air_pressure_kpa)
        ]
        n = len(active)
        if n == 0:
            return ZoneAlignmentSummary(
                zone_idx=zone_idx,
                count=0,
                anchor_gsm=config.baseline_offset_gsm,
                mean_gsm=config.baseline_offset_gsm,
                variance_gsm=0.0,
                std_gsm=0.0,
                mean_pressure_kpa=config.pressure_nominal_kpa,
                empty_zone=True,
                zero_variance_guarded=True,
            )

        ordered = sorted(active, key=lambda item: item.canonical_key())
        anchor_gsm = ordered[0].coating_gsm
        anchor_pressure = ordered[0].air_pressure_kpa

        shifted_gsm = [f.coating_gsm - anchor_gsm for f in ordered]
        mean_dx = self._compensated_sum(shifted_gsm) / n
        mean_gsm = anchor_gsm + mean_dx

        sq_diffs = [(dx - mean_dx) * (dx - mean_dx) for dx in shifted_gsm]
        m2 = self._compensated_sum(sq_diffs)
        variance_gsm = max(0.0, m2 / n)
        std_gsm = math.sqrt(variance_gsm)

        shifted_pressure = [f.air_pressure_kpa - anchor_pressure for f in ordered]
        mean_pressure = anchor_pressure + (self._compensated_sum(shifted_pressure) / n)

        zero_var = std_gsm <= config.zero_var_eps
        return ZoneAlignmentSummary(
            zone_idx=zone_idx,
            count=n,
            anchor_gsm=anchor_gsm,
            mean_gsm=mean_gsm,
            variance_gsm=0.0 if zero_var else variance_gsm,
            std_gsm=0.0 if zero_var else std_gsm,
            mean_pressure_kpa=mean_pressure,
            empty_zone=False,
            zero_variance_guarded=zero_var,
        )

    def align_frames(
        self,
        frames: Sequence[CoilGaugeFrame],
        config: GaugeAlignConfig,
        expected_zones: Sequence[int] | None = None,
    ) -> GaugeAlignResult:
        """Center and normalize active frames per zone without catastrophic cancellation."""
        by_zone: dict[int, list[CoilGaugeFrame]] = {}
        skipped = 0

        if expected_zones is not None:
            for z_idx in expected_zones:
                by_zone.setdefault(int(z_idx), [])

        for frame in frames:
            if (
                not frame.mask_valid
                or frame.is_padding
                or frame.is_weld_seam
                or not math.isfinite(frame.coating_gsm)
                or not math.isfinite(frame.air_pressure_kpa)
                or not math.isfinite(frame.lip_gap_mm)
            ):
                skipped += 1
                continue
            by_zone.setdefault(frame.zone_idx, []).append(frame)

        zone_summaries: dict[int, ZoneAlignmentSummary] = {}
        aligned_points: list[AlignedGaugePoint] = []

        for z_idx in sorted(by_zone.keys()):
            zone_frames = sorted(by_zone[z_idx], key=lambda item: item.canonical_key())
            summary = self.summarize_zone(z_idx, zone_frames, config)
            zone_summaries[z_idx] = summary

            if summary.empty_zone:
                continue

            for frame in zone_frames:
                # Shift against zone anchor first so high baselines cancel cleanly.
                dx_from_mean = (frame.coating_gsm - summary.anchor_gsm) - (
                    summary.mean_gsm - summary.anchor_gsm
                )
                if summary.zero_variance_guarded:
                    zscore = 0.0
                else:
                    zscore = dx_from_mean / summary.std_gsm

                coating_residual = frame.coating_gsm - config.target_gsm
                pressure_residual = frame.air_pressure_kpa - config.pressure_nominal_kpa
                gap_residual = frame.lip_gap_mm - config.gap_nominal_mm

                aligned_points.append(
                    AlignedGaugePoint(
                        coil_id=frame.coil_id,
                        zone_idx=frame.zone_idx,
                        ts_ms=frame.ts_ms,
                        shard_id=frame.shard_id,
                        coating_gsm=frame.coating_gsm,
                        coating_residual_gsm=coating_residual,
                        coating_zscore=zscore,
                        pressure_residual_kpa=pressure_residual,
                        gap_residual_mm=gap_residual,
                        dross_logit=frame.dross_logit,
                        policy_version=config.policy_version,
                    )
                )

        aligned_points.sort(key=lambda pt: pt.canonical_key())
        return GaugeAlignResult(
            policy_version=config.policy_version,
            points=tuple(aligned_points),
            zone_summaries=zone_summaries,
            skipped_inactive_count=skipped,
        )

    def compute_shifted_variance(self, values: Sequence[float]) -> tuple[float, float]:
        """Standalone shifted-center (mean, variance) utility for high-offset signals."""
        finite_vals = [v for v in values if math.isfinite(v)]
        n = len(finite_vals)
        if n == 0:
            return (0.0, 0.0)
        anchor = finite_vals[0]
        shifted = [v - anchor for v in finite_vals]
        mean_dx = self._compensated_sum(shifted) / n
        m2 = self._compensated_sum([(dx - mean_dx) * (dx - mean_dx) for dx in shifted])
        return (anchor + mean_dx, max(0.0, m2 / n))
