"""Unit tests for coating_param_step subpackage."""

from __future__ import annotations

import unittest

from galv_knife_reduce.airknife_shard_agg import AirKnifeShardAggregator
from galv_knife_reduce.coating_param_step import (
    CoatingParamStepper,
    StalePolicyVersionError,
)
from galv_knife_reduce.galv_policy_store import GalvPolicyVersion
from galv_knife_reduce.strip_coil_intake import StripCoilIntakeService


class TestCoatingParamStep(unittest.TestCase):
    def setUp(self) -> None:
        self.agg = AirKnifeShardAggregator()
        self.intake = StripCoilIntakeService()
        self.policy_v1 = GalvPolicyVersion(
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
        self.policy_v2 = GalvPolicyVersion(
            version=2,
            policy_name="v2",
            target_gsm=125.0,
            baseline_offset_gsm=125.0,
            pressure_nominal_kpa=36.0,
            gap_nominal_mm=1.10,
            dross_z_threshold=2.3,
            step_lr=0.05,
            grad_clip=0.30,
            decay_factor=0.90,
            created_ts_ms=1_700_000_001_000,
        )

    def test_micro_batch_accumulation_equals_full_batch_commit(self) -> None:
        frames = self.intake.generate_synthetic_coil_frames(num_coils=5, zones_per_coil=4, frames_per_zone=4)
        full_batch = self.agg.reduce_frames(frames, shard_id="full", policy_version=1)
        full_stepper = CoatingParamStepper(policy_version=1)
        full_stepper.accumulate_shard(full_batch, self.policy_v1)
        full_res = full_stepper.commit_step(self.policy_v1)

        micro_stepper = CoatingParamStepper(policy_version=1)
        for idx in range(0, len(frames), 7):
            chunk = self.agg.reduce_frames(frames[idx : idx + 7], shard_id=f"m-{idx}", policy_version=1)
            micro_stepper.accumulate_shard(chunk, self.policy_v1)
        micro_res = micro_stepper.commit_step(self.policy_v1)

        self.assertEqual(full_res.committed_samples, micro_res.committed_samples)
        for z_idx, f_off in full_res.zone_offsets.items():
            m_off = micro_res.zone_offsets[z_idx]
            self.assertLessEqual(abs(f_off.pressure_offset_kpa - m_off.pressure_offset_kpa), 1e-12)
            self.assertLessEqual(abs(f_off.gap_offset_mm - m_off.gap_offset_mm), 1e-12)

    def test_gradient_clipping_bounds_large_coating_error(self) -> None:
        frames = self.intake.generate_synthetic_coil_frames(
            num_coils=2,
            zones_per_coil=2,
            frames_per_zone=2,
            baseline_offset_gsm=240.0,
        )
        batch = self.agg.reduce_frames(frames, shard_id="extreme", policy_version=1)
        stepper = CoatingParamStepper(policy_version=1)
        stepper.accumulate_shard(batch, self.policy_v1)
        res = stepper.commit_step(self.policy_v1)
        self.assertLessEqual(res.max_abs_clipped_grad, self.policy_v1.grad_clip + 1e-12)
        for off in res.zone_offsets.values():
            self.assertAlmostEqual(off.pressure_offset_kpa, self.policy_v1.step_lr * self.policy_v1.grad_clip, places=12)

    def test_exponential_decay_across_consecutive_commits(self) -> None:
        frames = self.intake.generate_synthetic_coil_frames(num_coils=2, zones_per_coil=2, frames_per_zone=2)
        batch = self.agg.reduce_frames(frames, shard_id="s1", policy_version=1)
        stepper = CoatingParamStepper(policy_version=1)
        stepper.accumulate_shard(batch, self.policy_v1)
        step1 = stepper.commit_step(self.policy_v1)
        stepper.accumulate_shard(batch, self.policy_v1)
        step2 = stepper.commit_step(self.policy_v1)

        z0_1 = step1.zone_offsets[0]
        z0_2 = step2.zone_offsets[0]
        expected_p2 = self.policy_v1.decay_factor * z0_1.pressure_offset_kpa + self.policy_v1.step_lr * z0_1.last_clipped_grad
        self.assertAlmostEqual(z0_2.pressure_offset_kpa, expected_p2, places=12)
        self.assertEqual(z0_2.step_count, 2)

    def test_stale_policy_version_blocks_accumulate_and_commit(self) -> None:
        frames = self.intake.generate_synthetic_coil_frames(num_coils=2, zones_per_coil=2, frames_per_zone=2)
        b_v1 = self.agg.reduce_frames(frames, shard_id="v1", policy_version=1)
        b_v2 = self.agg.reduce_frames(frames, shard_id="v2", policy_version=2)

        stepper = CoatingParamStepper(policy_version=1)
        with self.assertRaises(StalePolicyVersionError):
            stepper.accumulate_shard(b_v2, self.policy_v1)
        stepper.accumulate_shard(b_v1, self.policy_v1)
        with self.assertRaises(StalePolicyVersionError):
            stepper.commit_step(self.policy_v2)

    def test_reset_for_policy_isolates_pending_and_committed_offsets(self) -> None:
        frames = self.intake.generate_synthetic_coil_frames(num_coils=2, zones_per_coil=2, frames_per_zone=2)
        b_v1 = self.agg.reduce_frames(frames, shard_id="v1", policy_version=1)
        stepper = CoatingParamStepper(policy_version=1)
        stepper.accumulate_shard(b_v1, self.policy_v1)
        stepper.commit_step(self.policy_v1)
        stepper.accumulate_shard(b_v1, self.policy_v1)
        self.assertGreater(stepper.snapshot().pending_sample_count, 0)

        state = stepper.reset_for_policy(self.policy_v2)
        self.assertEqual(state.policy_version, 2)
        self.assertEqual(state.pending_sample_count, 0)
        self.assertEqual(state.pending_micro_batches, 0)
        self.assertEqual(len(state.zone_offsets), 0)
        self.assertEqual(state.isolation_resets, 1)

    def test_empty_commit_is_noop_and_preserves_state(self) -> None:
        stepper = CoatingParamStepper(policy_version=1)
        res = stepper.commit_step(self.policy_v1)
        self.assertEqual(res.committed_samples, 0)
        self.assertEqual(res.applied_micro_batches, 0)
        self.assertEqual(stepper.snapshot().total_committed_steps, 0)

    def test_snapshot_serialization_structure(self) -> None:
        frames = self.intake.generate_synthetic_coil_frames(num_coils=1, zones_per_coil=2, frames_per_zone=2)
        batch = self.agg.reduce_frames(frames, shard_id="s", policy_version=1)
        stepper = CoatingParamStepper(policy_version=1)
        stepper.accumulate_shard(batch, self.policy_v1)
        res = stepper.commit_step(self.policy_v1)
        payload = res.to_dict()
        self.assertEqual(payload["policy_version"], 1)
        self.assertIn("0", payload["zone_offsets"])


if __name__ == "__main__":
    unittest.main()
