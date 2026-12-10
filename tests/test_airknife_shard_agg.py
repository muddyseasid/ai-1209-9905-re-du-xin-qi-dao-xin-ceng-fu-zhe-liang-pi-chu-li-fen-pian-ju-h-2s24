"""Unit tests for airknife_shard_agg subpackage."""

from __future__ import annotations

import random
import unittest

from galv_knife_reduce.airknife_shard_agg import AirKnifeShardAggregator
from galv_knife_reduce.strip_coil_intake import CoilGaugeFrame, StripCoilIntakeService


class TestAirKnifeShardAgg(unittest.TestCase):
    def setUp(self) -> None:
        self.agg = AirKnifeShardAggregator()
        self.intake = StripCoilIntakeService()

    def _sample_frames(self, offset: float = 120.0) -> list[CoilGaugeFrame]:
        return self.intake.generate_synthetic_coil_frames(
            num_coils=6,
            zones_per_coil=5,
            frames_per_zone=4,
            baseline_offset_gsm=offset,
        )

    def test_single_micro_full_shuffled_shard_exact_parity(self) -> None:
        frames = self._sample_frames(offset=120.0)
        full = self.agg.reduce_frames(frames, shard_id="full", policy_version=1)

        singles = [self.agg.reduce_frames([f], shard_id=f"s-{i}") for i, f in enumerate(frames)]
        single_merged = self.agg.merge_batches(singles, "single-merged", policy_version=1)

        micros = [
            self.agg.reduce_frames(frames[i : i + 9], shard_id=f"m-{i}")
            for i in range(0, len(frames), 9)
        ]
        micro_merged = self.agg.merge_batches(micros, "micro-merged", policy_version=1)

        shuffled = list(frames)
        random.Random(42).shuffle(shuffled)
        shuf_batch = self.agg.reduce_frames(shuffled, shard_id="shuffled")

        shards = self.intake.partition_by_shard(frames, num_shards=4)
        shard_batches = [self.agg.reduce_frames(b, shard_id=f"sh-{i}") for i, b in enumerate(shards)]
        shard_merged = self.agg.merge_batches(shard_batches, "shard-merged", policy_version=1)

        for candidate in (single_merged, micro_merged, shuf_batch, shard_merged):
            self.assertEqual(full.total_active_count, candidate.total_active_count)
            for z_idx, base_acc in full.zone_states.items():
                cand_acc = candidate.zone_states[z_idx]
                self.assertEqual(base_acc.count, cand_acc.count)
                self.assertLessEqual(abs(base_acc.mean_gsm - cand_acc.mean_gsm), 1e-12)
                self.assertLessEqual(abs(base_acc.variance_gsm - cand_acc.variance_gsm), 1e-12)
                self.assertLessEqual(abs(base_acc.mean_pressure_kpa - cand_acc.mean_pressure_kpa), 1e-12)

    def test_high_offset_shard_merge_prevents_cancellation(self) -> None:
        offset = 1e8
        frames = self._sample_frames(offset=offset)
        full = self.agg.reduce_frames(frames, shard_id="full-hi")
        shards = self.intake.partition_by_shard(frames, num_shards=3)
        merged = self.agg.merge_batches(
            [self.agg.reduce_frames(b, shard_id=f"hi-{i}") for i, b in enumerate(shards)],
            merged_shard_id="merged-hi",
        )
        for z_idx, acc in full.zone_states.items():
            m_acc = merged.zone_states[z_idx]
            self.assertGreaterEqual(m_acc.variance_gsm, 0.0)
            self.assertLessEqual(abs(acc.mean_gsm - m_acc.mean_gsm), 1e-9)
            self.assertLessEqual(abs(acc.variance_gsm - m_acc.variance_gsm), 1e-10)

    def test_retract_batch_matches_direct_remaining_reduction(self) -> None:
        frames = self._sample_frames()
        shards = self.intake.partition_by_shard(frames, num_shards=3)
        batches = [self.agg.reduce_frames(b, shard_id=f"s-{i}") for i, b in enumerate(shards)]
        merged_all = self.agg.merge_batches(batches, "all", policy_version=1)
        after_retract = self.agg.retract_batch(merged_all, batches[1], "after-retract")
        direct = self.agg.merge_batches([batches[0], batches[2]], "direct", policy_version=1)

        self.assertEqual(after_retract.total_active_count, direct.total_active_count)
        for z_idx, d_acc in direct.zone_states.items():
            r_acc = after_retract.zone_states[z_idx]
            self.assertEqual(r_acc.count, d_acc.count)
            self.assertLessEqual(abs(r_acc.mean_gsm - d_acc.mean_gsm), 1e-12)
            self.assertLessEqual(abs(r_acc.variance_gsm - d_acc.variance_gsm), 1e-12)

    def test_retract_entire_shard_clears_zone_cleanly(self) -> None:
        frames = self._sample_frames()[:6]
        batch = self.agg.reduce_frames(frames, shard_id="only")
        cleared = self.agg.retract_batch(batch, batch, "empty")
        self.assertEqual(cleared.total_active_count, 0)
        self.assertEqual(len(cleared.zone_states), 0)

    def test_padding_and_weld_frames_contribute_zero(self) -> None:
        frames = self._sample_frames()
        wm = max(f.ts_ms for f in frames) + 50
        padded = self.intake.inject_padding_slots(frames, pad_count=14, watermark_ms=wm)
        clean_res = self.agg.reduce_frames(frames, shard_id="clean")
        pad_res = self.agg.reduce_frames(padded, shard_id="padded")
        self.assertEqual(clean_res.digest, pad_res.digest)
        self.assertEqual(clean_res.total_active_count, pad_res.total_active_count)

    def test_merge_commutativity_and_zone_mismatch_guard(self) -> None:
        frames = self._sample_frames()
        a = self.agg.reduce_frames(frames[:30], shard_id="a")
        b = self.agg.reduce_frames(frames[30:], shard_id="b")
        ab = self.agg.merge_batches([a, b], "ab")
        ba = self.agg.merge_batches([b, a], "ba")
        self.assertEqual(ab.digest, ba.digest)
        with self.assertRaises(ValueError):
            self.agg.merge_zone_states(a.zone_states[0], b.zone_states[1])

    def test_merge_rejects_mismatched_policy_versions(self) -> None:
        frames = self._sample_frames()[:12]
        v1 = self.agg.reduce_frames(frames, shard_id="v1", policy_version=1)
        v2 = self.agg.reduce_frames(frames, shard_id="v2", policy_version=2)
        with self.assertRaises(ValueError):
            self.agg.merge_batches([v1, v2], "bad", policy_version=1)


if __name__ == "__main__":
    unittest.main()
