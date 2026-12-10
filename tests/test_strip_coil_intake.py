"""Unit tests for strip_coil_intake subpackage."""

from __future__ import annotations

import math
import random
import unittest

from galv_knife_reduce.strip_coil_intake import (
    CoilGaugeFrame,
    FrameRejectReason,
    IntakeConfig,
    IntakeValidationError,
    StripCoilIntakeService,
)


class TestStripCoilIntake(unittest.TestCase):
    def setUp(self) -> None:
        self.svc = StripCoilIntakeService()

    def _frame(self, **overrides: object) -> CoilGaugeFrame:
        base: dict[str, object] = {
            "coil_id": "CGL-001",
            "zone_idx": 1,
            "ts_ms": 1_700_000_000_100,
            "coating_gsm": 120.4,
            "air_pressure_kpa": 34.2,
            "strip_speed_mpm": 136.0,
            "lip_gap_mm": 1.14,
            "dross_logit": -1.2,
        }
        base.update(overrides)
        return CoilGaugeFrame(**base)  # type: ignore[arg-type]

    def test_causal_watermark_blocks_future_frames(self) -> None:
        watermark = 1_700_000_000_200
        frames = [
            self._frame(ts_ms=watermark - 50),
            self._frame(ts_ms=watermark),
            self._frame(ts_ms=watermark + 1, coating_gsm=999.0),
            self._frame(ts_ms=watermark + 500, coating_gsm=888.0),
        ]
        result = self.svc.ingest_frames(frames, IntakeConfig(watermark_ms=watermark))
        self.assertEqual(result.active_count, 2)
        self.assertEqual(result.future_blocked_count, 2)
        self.assertTrue(all(f.ts_ms <= watermark for f in result.canonical_frames))

    def test_weld_padding_explicit_mask_and_sentinels_isolated(self) -> None:
        wm = 1_700_000_000_500
        frames = [
            self._frame(ts_ms=wm - 10),
            self._frame(ts_ms=wm - 9, is_weld_seam=True, coating_gsm=5000.0),
            self._frame(ts_ms=wm - 8, is_padding=True, coating_gsm=-5000.0),
            self._frame(ts_ms=wm - 7, mask_valid=False, coating_gsm=4000.0),
            self._frame(ts_ms=wm - 6, coating_gsm=-999.0),
            self._frame(ts_ms=wm - 5, coating_gsm=math.nan),
            self._frame(ts_ms=wm - 4, strip_speed_mpm=-1.0),
        ]
        result = self.svc.ingest_frames(frames, IntakeConfig(watermark_ms=wm))
        self.assertEqual(result.active_count, 1)
        self.assertEqual(result.masked_count, 6)
        reasons = {r.reject_reason for r in result.records if not r.active}
        self.assertIn(FrameRejectReason.WELD_SEAM, reasons)
        self.assertIn(FrameRejectReason.PADDING_SLOT, reasons)
        self.assertIn(FrameRejectReason.EXPLICIT_MASK, reasons)
        self.assertIn(FrameRejectReason.SENTINEL_MISSING, reasons)
        self.assertIn(FrameRejectReason.NON_FINITE_SENSOR, reasons)
        self.assertIn(FrameRejectReason.NEGATIVE_SPEED, reasons)

    def test_canonical_ordering_is_shuffle_invariant(self) -> None:
        frames = self.svc.generate_synthetic_coil_frames(num_coils=4, zones_per_coil=4, frames_per_zone=3)
        wm = max(f.ts_ms for f in frames) + 10
        cfg = IntakeConfig(watermark_ms=wm)
        base_res = self.svc.ingest_frames(frames, cfg)

        shuffled = list(frames)
        random.Random(99).shuffle(shuffled)
        shuf_res = self.svc.ingest_frames(shuffled, cfg)

        self.assertEqual(base_res.digest, shuf_res.digest)
        self.assertEqual(base_res.canonical_frames, shuf_res.canonical_frames)

    def test_padding_injection_preserves_canonical_digest(self) -> None:
        frames = self.svc.generate_synthetic_coil_frames(num_coils=3, zones_per_coil=3, frames_per_zone=2)
        wm = max(f.ts_ms for f in frames) + 100
        cfg = IntakeConfig(watermark_ms=wm)
        clean_res = self.svc.ingest_frames(frames, cfg)

        padded = self.svc.inject_padding_slots(frames, pad_count=10, watermark_ms=wm)
        pad_res = self.svc.ingest_frames(padded, cfg)
        self.assertEqual(clean_res.digest, pad_res.digest)
        self.assertEqual(pad_res.masked_count, clean_res.masked_count + 10)

    def test_partition_by_shard_is_deterministic_and_lossless(self) -> None:
        frames = self.svc.generate_synthetic_coil_frames(num_coils=4, zones_per_coil=4, frames_per_zone=2)
        shards_a = self.svc.partition_by_shard(frames, num_shards=4)
        shards_b = self.svc.partition_by_shard(frames, num_shards=4)
        self.assertEqual(len(shards_a), 4)
        self.assertEqual(sum(len(s) for s in shards_a), len(frames))
        self.assertEqual(shards_a, shards_b)

    def test_out_of_range_zone_rejected(self) -> None:
        cfg = IntakeConfig(watermark_ms=1_700_000_000_500, max_zone_idx=5)
        bad_low = self._frame(zone_idx=-1)
        bad_high = self._frame(zone_idx=6)
        res = self.svc.ingest_frames([bad_low, bad_high], cfg)
        self.assertEqual(res.active_count, 0)
        self.assertTrue(all(r.reject_reason is FrameRejectReason.OUT_OF_RANGE_ZONE for r in res.records))

    def test_frame_from_dict_validation_error(self) -> None:
        with self.assertRaises(IntakeValidationError):
            CoilGaugeFrame.from_dict({"coil_id": "", "zone_idx": 0})
        with self.assertRaises(IntakeValidationError):
            self.svc.ingest_frames([], IntakeConfig(watermark_ms=-5))


if __name__ == "__main__":
    unittest.main()
