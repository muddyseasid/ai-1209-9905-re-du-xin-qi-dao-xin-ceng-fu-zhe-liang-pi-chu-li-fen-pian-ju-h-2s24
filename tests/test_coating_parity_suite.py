"""Unit tests for coating_parity_suite subpackage."""

from __future__ import annotations

import unittest

from galv_knife_reduce.coating_parity_suite import CoatingParitySuite
from galv_knife_reduce.galv_policy_store import GalvPolicyVersion
from galv_knife_reduce.strip_coil_intake import StripCoilIntakeService


class TestCoatingParitySuite(unittest.TestCase):
    def setUp(self) -> None:
        self.suite = CoatingParitySuite()
        self.intake = StripCoilIntakeService()
        self.policy = GalvPolicyVersion(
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

    def test_five_regime_parity_passes_under_1e12_tolerance(self) -> None:
        frames = self.intake.generate_synthetic_coil_frames(num_coils=6, zones_per_coil=5, frames_per_zone=4)
        wm = max(f.ts_ms for f in frames) + 100
        report = self.suite.verify_five_regime_parity(
            frames=frames,
            policy=self.policy,
            watermark_ms=wm,
            micro_batch_size=7,
            num_shards=4,
            pad_count=10,
        )
        self.assertTrue(report.passed)
        self.assertLessEqual(report.overall_max_delta, 1e-12)
        self.assertEqual(len(report.regimes), 5)

    def test_high_offset_five_regime_parity_remains_stable(self) -> None:
        frames = self.intake.generate_synthetic_coil_frames(
            num_coils=5,
            zones_per_coil=4,
            frames_per_zone=3,
            baseline_offset_gsm=1e6,
        )
        wm = max(f.ts_ms for f in frames) + 100
        hi_policy = GalvPolicyVersion(
            version=1,
            policy_name="hi-offset",
            target_gsm=1e6,
            baseline_offset_gsm=1e6,
            pressure_nominal_kpa=34.0,
            gap_nominal_mm=1.15,
            dross_z_threshold=2.75,
            step_lr=0.08,
            grad_clip=0.45,
            decay_factor=0.92,
            created_ts_ms=1_700_000_000_000,
        )
        report = self.suite.verify_five_regime_parity(
            frames=frames,
            policy=hi_policy,
            watermark_ms=wm,
            tolerance=1e-10,
        )
        self.assertTrue(report.passed)
        self.assertLessEqual(report.overall_max_delta, 1e-10)

    def test_fault_replay_passes_all_concurrency_retraction_and_rollback_checks(self) -> None:
        frames = self.intake.generate_synthetic_coil_frames(num_coils=6, zones_per_coil=5, frames_per_zone=3)
        wm = max(f.ts_ms for f in frames) + 50
        report = self.suite.run_fault_replay(frames=frames, watermark_ms=wm)
        self.assertTrue(report.passed)
        self.assertTrue(report.idempotent_replay_verified)
        self.assertTrue(report.optimistic_lock_conflict_caught)
        self.assertTrue(report.stale_accumulator_blocked)
        self.assertLessEqual(report.retraction_max_delta, 1e-12)
        self.assertEqual(report.rollback_version, 1)
        self.assertEqual(report.isolation_resets, 2)

    def test_linear_memory_benchmark_reports_bounded_scaling(self) -> None:
        bench = self.suite.run_linear_memory_benchmark(num_items=144, batch_size=24)
        self.assertEqual(bench.items_processed, 144)
        self.assertGreater(bench.throughput_items_per_sec, 0.0)
        self.assertGreaterEqual(bench.p95_batch_latency_ms, 0.0)
        self.assertLess(bench.memory_growth_ratio, 3.0)

    def test_parity_report_and_bench_serialization(self) -> None:
        frames = self.intake.generate_synthetic_coil_frames(num_coils=3, zones_per_coil=3, frames_per_zone=2)
        wm = max(f.ts_ms for f in frames) + 10
        p_dict = self.suite.verify_five_regime_parity(frames, self.policy, wm).to_dict()
        b_dict = self.suite.run_linear_memory_benchmark(num_items=72, batch_size=24).to_dict()
        self.assertIn("regimes", p_dict)
        self.assertIn("memory_growth_ratio", b_dict)

    def test_parity_respects_watermark_fence_across_all_regimes(self) -> None:
        frames = self.intake.generate_synthetic_coil_frames(num_coils=4, zones_per_coil=4, frames_per_zone=4)
        sorted_ts = sorted(f.ts_ms for f in frames)
        mid_wm = sorted_ts[len(sorted_ts) // 2]
        report = self.suite.verify_five_regime_parity(frames, self.policy, watermark_ms=mid_wm)
        self.assertTrue(report.passed)
        self.assertLess(report.baseline_active_count, len(frames))


if __name__ == "__main__":
    unittest.main()
