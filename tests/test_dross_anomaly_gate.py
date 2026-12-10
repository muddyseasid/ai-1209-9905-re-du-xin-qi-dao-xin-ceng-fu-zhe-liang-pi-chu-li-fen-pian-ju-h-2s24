"""Unit tests for dross_anomaly_gate subpackage."""

from __future__ import annotations

import math
import unittest

from galv_knife_reduce.airknife_shard_agg import AirKnifeShardAggregator
from galv_knife_reduce.dross_anomaly_gate import DrossAnomalyGate, DrossVerdict
from galv_knife_reduce.galv_policy_store import GalvPolicyVersion
from galv_knife_reduce.strip_coil_intake import CoilGaugeFrame, StripCoilIntakeService


class TestDrossAnomalyGate(unittest.TestCase):
    def setUp(self) -> None:
        self.gate = DrossAnomalyGate()
        self.agg = AirKnifeShardAggregator()
        self.intake = StripCoilIntakeService()
        self.policy = GalvPolicyVersion(
            version=1,
            policy_name="v1",
            target_gsm=120.0,
            baseline_offset_gsm=120.0,
            pressure_nominal_kpa=34.0,
            gap_nominal_mm=1.15,
            dross_z_threshold=2.5,
            step_lr=0.08,
            grad_clip=0.45,
            decay_factor=0.92,
            created_ts_ms=1_700_000_000_000,
        )

    def test_extreme_positive_logits_avoid_overflow(self) -> None:
        weights = self.gate.stable_masked_weights([1200.0, 1201.0, 1199.0], [True, True, True])
        self.assertTrue(all(math.isfinite(w) and w > 0.0 for w in weights))
        self.assertAlmostEqual(sum(weights), 1.0, places=12)
        self.assertGreater(weights[1], weights[0])
        self.assertGreater(weights[0], weights[2])

    def test_extreme_negative_logits_avoid_underflow_nan(self) -> None:
        weights = self.gate.stable_masked_weights([-1200.0, -1198.0, -1202.0], [True, True, True])
        self.assertTrue(all(math.isfinite(w) for w in weights))
        self.assertAlmostEqual(sum(weights), 1.0, places=12)
        self.assertGreater(weights[1], weights[0])

    def test_masked_slots_receive_zero_weight_even_with_huge_decoy_logit(self) -> None:
        weights = self.gate.stable_masked_weights(
            [1.0, 2.0, 9999.0, -9999.0],
            [True, True, False, False],
        )
        self.assertEqual(weights[2], 0.0)
        self.assertEqual(weights[3], 0.0)
        self.assertAlmostEqual(weights[0] + weights[1], 1.0, places=12)

    def test_all_masked_slots_return_all_zeros(self) -> None:
        weights = self.gate.stable_masked_weights([10.0, 20.0], [False, False])
        self.assertEqual(weights, [0.0, 0.0])

    def test_quarantines_edge_dross_coil_and_keeps_clean_coils(self) -> None:
        frames = self.intake.generate_synthetic_coil_frames(
            num_coils=6,
            zones_per_coil=6,
            frames_per_zone=4,
            include_anomalies=True,
        )
        shard = self.agg.reduce_frames(frames, shard_id="s0", policy_version=1)
        report = self.gate.evaluate_coils(frames, shard, self.policy)
        self.assertIn("CGL-26-0006", report.quarantined_coils)
        self.assertIn("CGL-26-0001", report.clean_coils)
        self.assertEqual(report.assessments["CGL-26-0006"].verdict, DrossVerdict.QUARANTINED)

    def test_masked_padding_coil_does_not_trigger_quarantine(self) -> None:
        decoy_frames = [
            CoilGaugeFrame(
                coil_id="PAD-ONLY",
                zone_idx=0,
                ts_ms=1_700_000_000_000 + i,
                coating_gsm=950.0,
                air_pressure_kpa=50.0,
                strip_speed_mpm=120.0,
                lip_gap_mm=1.2,
                dross_logit=1500.0,
                is_padding=True,
                mask_valid=False,
            )
            for i in range(4)
        ]
        shard = self.agg.reduce_frames(decoy_frames, shard_id="empty", policy_version=1)
        report = self.gate.evaluate_coils(decoy_frames, shard, self.policy)
        self.assertEqual(len(report.quarantined_coils), 0)
        self.assertEqual(report.assessments["PAD-ONLY"].verdict, DrossVerdict.NO_ACTIVE_DATA)

    def test_stricter_policy_threshold_propagates_to_verdicts(self) -> None:
        frames = [
            CoilGaugeFrame("C-NORM", 0, 100, 120.0, 34.0, 130.0, 1.15, dross_logit=0.0),
            CoilGaugeFrame("C-NORM", 0, 101, 120.5, 34.0, 130.0, 1.15, dross_logit=0.0),
            CoilGaugeFrame("C-NORM", 0, 102, 119.5, 34.0, 130.0, 1.15, dross_logit=0.0),
            CoilGaugeFrame("C-MID", 0, 103, 125.0, 34.0, 130.0, 1.15, dross_logit=2.0),
        ]
        shard = self.agg.reduce_frames(frames, shard_id="s", policy_version=1)
        relaxed = self.gate.evaluate_coils(frames, shard, self.policy)
        strict_policy = GalvPolicyVersion(
            version=2,
            policy_name="strict",
            target_gsm=120.0,
            baseline_offset_gsm=120.0,
            pressure_nominal_kpa=34.0,
            gap_nominal_mm=1.15,
            dross_z_threshold=1.5,
            step_lr=0.08,
            grad_clip=0.45,
            decay_factor=0.92,
            created_ts_ms=1_700_000_000_500,
        )
        strict = self.gate.evaluate_coils(frames, shard, strict_policy)
        self.assertNotIn("C-MID", relaxed.quarantined_coils)
        self.assertIn("C-MID", strict.quarantined_coils)
        self.assertEqual(strict.policy_version, 2)


if __name__ == "__main__":
    unittest.main()
