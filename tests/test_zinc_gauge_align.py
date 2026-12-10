"""Unit tests for zinc_gauge_align subpackage."""

from __future__ import annotations

import math
import unittest

from galv_knife_reduce.strip_coil_intake import CoilGaugeFrame
from galv_knife_reduce.zinc_gauge_align import GaugeAlignConfig, ZincGaugeAligner


class TestZincGaugeAlign(unittest.TestCase):
    def setUp(self) -> None:
        self.aligner = ZincGaugeAligner()

    def _frame(self, zone_idx: int, ts_ms: int, coating: float, **kwargs: object) -> CoilGaugeFrame:
        return CoilGaugeFrame(
            coil_id=str(kwargs.get("coil_id", "CGL-100")),
            zone_idx=zone_idx,
            ts_ms=ts_ms,
            coating_gsm=coating,
            air_pressure_kpa=float(kwargs.get("air_pressure_kpa", 34.0)),
            strip_speed_mpm=135.0,
            lip_gap_mm=float(kwargs.get("lip_gap_mm", 1.15)),
            dross_logit=float(kwargs.get("dross_logit", -1.0)),
            is_weld_seam=bool(kwargs.get("is_weld_seam", False)),
            is_padding=bool(kwargs.get("is_padding", False)),
            mask_valid=bool(kwargs.get("mask_valid", True)),
        )

    def test_high_baseline_catastrophic_cancellation_protection(self) -> None:
        offset = 1e8
        deltas = [1.0, 2.0, 3.0, 4.0]
        frames = [self._frame(0, 100 + i, offset + d) for i, d in enumerate(deltas)]
        cfg = GaugeAlignConfig(policy_version=1, target_gsm=offset + 2.5, baseline_offset_gsm=offset)
        result = self.aligner.align_frames(frames, cfg)
        summary = result.zone_summaries[0]

        self.assertFalse(summary.zero_variance_guarded)
        self.assertAlmostEqual(summary.mean_gsm, offset + 2.5, places=10)
        self.assertAlmostEqual(summary.variance_gsm, 1.25, places=12)
        self.assertAlmostEqual(summary.std_gsm, math.sqrt(1.25), places=12)
        self.assertTrue(all(math.isfinite(pt.coating_zscore) for pt in result.points))

    def test_zero_variance_zone_returns_safe_zero_zscore(self) -> None:
        frames = [self._frame(2, 200 + i, 120.0) for i in range(5)]
        result = self.aligner.align_frames(frames, GaugeAlignConfig())
        summary = result.zone_summaries[2]
        self.assertTrue(summary.zero_variance_guarded)
        self.assertEqual(summary.variance_gsm, 0.0)
        self.assertEqual(summary.std_gsm, 0.0)
        self.assertEqual([pt.coating_zscore for pt in result.points], [0.0] * 5)

    def test_empty_and_all_masked_zone_guard(self) -> None:
        masked_frames = [
            self._frame(3, 300, 999.0, is_padding=True, mask_valid=False),
            self._frame(3, 301, 888.0, is_weld_seam=True, mask_valid=False),
        ]
        result = self.aligner.align_frames(
            masked_frames,
            GaugeAlignConfig(baseline_offset_gsm=125.0, pressure_nominal_kpa=36.0),
            expected_zones=[0, 3],
        )
        self.assertEqual(len(result.points), 0)
        self.assertEqual(result.skipped_inactive_count, 2)
        self.assertTrue(result.zone_summaries[0].empty_zone)
        self.assertTrue(result.zone_summaries[3].empty_zone)
        self.assertEqual(result.zone_summaries[3].mean_gsm, 125.0)
        self.assertEqual(result.zone_summaries[3].mean_pressure_kpa, 36.0)

    def test_policy_version_and_residuals_propagate_to_points(self) -> None:
        frames = [
            self._frame(1, 10, 126.0, air_pressure_kpa=37.5, lip_gap_mm=1.25),
            self._frame(1, 20, 122.0, air_pressure_kpa=35.5, lip_gap_mm=1.15),
        ]
        cfg = GaugeAlignConfig(
            policy_version=4,
            target_gsm=124.0,
            pressure_nominal_kpa=35.0,
            gap_nominal_mm=1.10,
        )
        res = self.aligner.align_frames(frames, cfg)
        self.assertEqual(res.policy_version, 4)
        self.assertEqual(res.points[0].policy_version, 4)
        self.assertAlmostEqual(res.points[0].coating_residual_gsm, 2.0, places=12)
        self.assertAlmostEqual(res.points[0].pressure_residual_kpa, 2.5, places=12)
        self.assertAlmostEqual(res.points[0].gap_residual_mm, 0.15, places=12)

    def test_masked_decoys_do_not_shift_zone_mean_or_variance(self) -> None:
        clean = [self._frame(0, 10 + i, 118.0 + i * 2.0) for i in range(4)]
        with_decoys = clean + [
            self._frame(0, 50, 1e7, is_padding=True, mask_valid=False),
            self._frame(0, 51, -1e7, is_weld_seam=True),
        ]
        cfg = GaugeAlignConfig()
        r_clean = self.aligner.align_frames(clean, cfg)
        r_decoy = self.aligner.align_frames(with_decoys, cfg)
        self.assertEqual(r_clean.zone_summaries[0].mean_gsm, r_decoy.zone_summaries[0].mean_gsm)
        self.assertEqual(r_clean.zone_summaries[0].variance_gsm, r_decoy.zone_summaries[0].variance_gsm)

    def test_compute_shifted_variance_standalone_high_offset(self) -> None:
        mean, var = self.aligner.compute_shifted_variance([1e9 + 0.5, 1e9 + 1.5, 1e9 + 2.5])
        self.assertAlmostEqual(mean, 1e9 + 1.5, places=7)
        self.assertAlmostEqual(var, 2.0 / 3.0, places=12)

    def test_alignment_output_is_canonically_sorted(self) -> None:
        frames = [
            self._frame(2, 300, 121.0, coil_id="CGL-B"),
            self._frame(0, 100, 119.0, coil_id="CGL-A"),
            self._frame(2, 100, 120.0, coil_id="CGL-A"),
        ]
        res = self.aligner.align_frames(frames, GaugeAlignConfig())
        keys = [pt.canonical_key() for pt in res.points]
        self.assertEqual(keys, sorted(keys))


if __name__ == "__main__":
    unittest.main()
