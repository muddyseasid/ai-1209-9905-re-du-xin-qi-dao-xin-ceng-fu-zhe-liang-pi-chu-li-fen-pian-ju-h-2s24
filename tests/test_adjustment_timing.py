"""Unit tests for the system-side adjustment timing gate and receipt basis."""

from __future__ import annotations

import unittest

from galv_knife_reduce.adjustment_timing import (
    DECISION_APPLY_PROVISIONAL,
    DECISION_DEFER,
    DECISION_RECONCILE,
    DECISION_SETTLE,
    AdjustmentGroupRuntime,
    AdjustmentTimingGate,
    TimingPolicy,
)
from galv_knife_reduce.airknife_shard_agg import AirKnifeShardAggregator
from galv_knife_reduce.galv_policy_store import GalvPolicyVersion
from galv_knife_reduce.strip_coil_intake import IntakeConfig, StripCoilIntakeService


def _policy() -> GalvPolicyVersion:
    return GalvPolicyVersion(
        version=1,
        policy_name="v1",
        target_gsm=120.0,
        baseline_offset_gsm=120.0,
        pressure_nominal_kpa=34.0,
        gap_nominal_mm=1.15,
        dross_z_threshold=2.75,
        step_lr=0.08,
        grad_clip=0.45,
        decay_factor=0.92,
        created_ts_ms=1_700_000_000_000,
    )


class TestAdjustmentTimingGate(unittest.TestCase):
    def setUp(self) -> None:
        self.gate = AdjustmentTimingGate()
        self.intake = StripCoilIntakeService()
        self.agg = AirKnifeShardAggregator()
        frames = self.intake.generate_synthetic_coil_frames(
            num_coils=1, zones_per_coil=4, frames_per_zone=4, include_anomalies=False
        )
        wm = max(f.ts_ms for f in frames) + 100
        self.frames = self.intake.ingest_frames(frames, IntakeConfig(watermark_ms=wm)).canonical_frames
        self.slices = [list(self.frames[i::4]) for i in range(4)]
        self.policy = _policy()

    def _merged(self, indices: tuple[int, ...]):
        batches = [
            self.agg.reduce_frames(self.slices[i], f"g-shard-{i}", 1, 1.15) for i in indices
        ]
        return self.agg.merge_batches(batches, "g-merged", 1)

    def test_quorum_completion_settles_canonical(self) -> None:
        group = AdjustmentGroupRuntime("v1-g", "g", 1, expected_batch_count=4)
        for i in range(4):
            group.mark_batch(f"b{i}", f"s{i}")
        decision = self.gate.evaluate(group, self._merged((0, 1, 2, 3)), self.policy)
        self.assertEqual(decision.decision, DECISION_SETTLE)
        self.assertTrue(decision.applied)
        self.assertEqual(decision.coverage_ratio, 1.0)
        self.assertIn("declared_quorum_reached", decision.reason_codes)
        self.assertEqual(decision.damping_factor, 1.0)
        # Canonical offsets must be present and finite for every represented zone.
        self.assertEqual(set(decision.canonical_offsets.keys()), {0, 1, 2, 3})
        for offset in decision.canonical_offsets.values():
            self.assertAlmostEqual(abs(offset.pressure_offset_kpa) <= 0.45, True)

    def test_self_contained_batch_settles_immediately(self) -> None:
        group = AdjustmentGroupRuntime("v1-b", "b", 1)
        group.mark_batch("only", "s")
        decision = self.gate.evaluate(group, self._merged((0,)), self.policy)
        self.assertEqual(decision.decision, DECISION_SETTLE)
        self.assertIn("self_contained_batch", decision.reason_codes)

    def test_severe_under_coverage_defers(self) -> None:
        group = AdjustmentGroupRuntime("v1-g", "g", 1, expected_batch_count=10)
        group.mark_batch("b0", "s0")
        decision = self.gate.evaluate(group, self._merged((0,)), self.policy)
        self.assertEqual(decision.decision, DECISION_DEFER)
        self.assertFalse(decision.applied)
        self.assertIn("coverage_below_threshold", decision.reason_codes)
        self.assertIsNotNone(decision.coverage_ratio)
        self.assertAlmostEqual(decision.coverage_ratio, 0.1)

    def test_coverage_and_stability_enable_damped_provisional_move(self) -> None:
        permissive = TimingPolicy(stability_abs_tol=1e9, stability_rel_tol=1e9)
        group = AdjustmentGroupRuntime("v1-g", "g", 1, expected_batch_count=4)
        group.mark_batch("b0", "s0")
        first = self.gate.evaluate(group, self._merged((0,)), self.policy, permissive)
        self.assertEqual(first.decision, DECISION_DEFER)
        self.gate.advance_baseline(group, first)

        group.mark_batch("b1", "s1")
        second = self.gate.evaluate(group, self._merged((0, 1)), self.policy, permissive)
        self.assertEqual(second.decision, DECISION_APPLY_PROVISIONAL)
        self.assertTrue(second.applied)
        self.assertIn("coverage_threshold_met", second.reason_codes)
        self.assertIn("gradient_stable", second.reason_codes)
        self.assertGreater(second.damping_factor, 0.0)
        self.assertLessEqual(second.damping_factor, 1.0)
        # The receipt basis is a complete, JSON-friendly evidence document.
        basis = second.basis
        for key in (
            "timing_policy",
            "coverage_ratio",
            "coverage_threshold",
            "gradient_drift",
            "gradient_stable",
            "damping_factor",
            "trigger",
            "evidence",
        ):
            self.assertIn(key, basis)
        self.assertEqual(basis["evidence"]["received_batch_ids"], ["b0", "b1"])

    def test_unstable_gradient_defers_early_move(self) -> None:
        strict = TimingPolicy(stability_abs_tol=0.0, stability_rel_tol=0.0)
        group = AdjustmentGroupRuntime("v1-g", "g", 1, expected_batch_count=4)
        group.mark_batch("b0", "s0")
        first = self.gate.evaluate(group, self._merged((0,)), self.policy, strict)
        self.gate.advance_baseline(group, first)
        group.mark_batch("b1", "s1")
        second = self.gate.evaluate(group, self._merged((0, 1)), self.policy, strict)
        self.assertEqual(second.decision, DECISION_DEFER)
        self.assertIn("gradient_drift_above_tolerance", second.reason_codes)

    def test_forced_reconcile_uses_canonical_full_gain(self) -> None:
        group = AdjustmentGroupRuntime("v1-g", "g", 1, expected_batch_count=4)
        for i in (0, 1, 3):  # batch 2 was retracted
            group.mark_batch(f"b{i}", f"s{i}")
        decision = self.gate.evaluate(
            group,
            self._merged((0, 1, 3)),
            self.policy,
            force_decision=DECISION_RECONCILE,
            extra_reasons=("retraction_valid_only_rebuild",),
        )
        self.assertEqual(decision.decision, DECISION_RECONCILE)
        self.assertEqual(decision.damping_factor, 1.0)
        self.assertIn("retraction_valid_only_rebuild", decision.reason_codes)

    def test_forced_settle_overrides_coverage(self) -> None:
        group = AdjustmentGroupRuntime("v1-g", "g", 1, expected_batch_count=99)
        group.mark_batch("b0", "s0")
        decision = self.gate.evaluate(
            group, self._merged((0,)), self.policy, force_decision=DECISION_SETTLE
        )
        self.assertEqual(decision.decision, DECISION_SETTLE)
        self.assertTrue(decision.applied)

    def test_timing_policy_dict_normalization(self) -> None:
        policy = TimingPolicy.from_dict(
            {
                "min_coverage_ratio": 1.7,
                "min_damping": -0.2,
                "max_damping": 0.4,
                "min_active_samples": -3,
                "unknown_key": "ignored",
            }
        )
        self.assertEqual(policy.min_coverage_ratio, 1.0)
        self.assertEqual(policy.min_damping, 0.0)
        self.assertEqual(policy.max_damping, 0.4)
        self.assertEqual(policy.min_active_samples, 0)
        self.assertEqual(TimingPolicy.from_dict(None).min_coverage_ratio, 0.5)

    def test_decision_serialization_contains_basis_aliases(self) -> None:
        group = AdjustmentGroupRuntime("v1-g", "g", 1, expected_batch_count=2)
        group.mark_batch("b0", "s0")
        decision = self.gate.evaluate(group, self._merged((0,)), self.policy)
        payload = decision.to_dict()
        self.assertIn("decision_basis", payload)
        self.assertIn("basis", payload)
        self.assertIn("zone_offsets", payload)
        self.assertIn("canonical_zone_offsets", payload)
        # Serialization must be JSON-safe.
        import json

        json.dumps(payload, ensure_ascii=False)


if __name__ == "__main__":
    unittest.main()
