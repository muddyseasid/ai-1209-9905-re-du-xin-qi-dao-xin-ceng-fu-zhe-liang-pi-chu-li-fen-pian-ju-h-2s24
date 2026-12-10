"""Strip coil coating gauge intake, causal watermark fencing, and canonical ordering."""

from __future__ import annotations

import hashlib
import math
from typing import Sequence

from .dto import (
    CoilGaugeFrame,
    FrameRejectReason,
    IntakeBatchResult,
    IntakeConfig,
    IntakeValidationError,
    MaskedFrameRecord,
)


class StripCoilIntakeService:
    """Validates, fences, masks, and canonically orders galvanizing gauge frames."""

    @staticmethod
    def _is_sentinel(value: float, sentinels: tuple[float, ...]) -> bool:
        for sentinel in sentinels:
            if math.isclose(value, sentinel, rel_tol=0.0, abs_tol=1e-9):
                return True
        return False

    def classify_frame(
        self,
        frame: CoilGaugeFrame,
        config: IntakeConfig,
    ) -> MaskedFrameRecord:
        """Apply causal timestamp watermark, weld/padding mask, and sensor hygiene."""
        if frame.ts_ms > config.watermark_ms:
            return MaskedFrameRecord(frame, False, FrameRejectReason.FUTURE_WATERMARK)
        if frame.is_padding:
            return MaskedFrameRecord(frame, False, FrameRejectReason.PADDING_SLOT)
        if frame.is_weld_seam:
            return MaskedFrameRecord(frame, False, FrameRejectReason.WELD_SEAM)
        if not frame.mask_valid:
            return MaskedFrameRecord(frame, False, FrameRejectReason.EXPLICIT_MASK)
        if frame.zone_idx < 0 or frame.zone_idx > config.max_zone_idx:
            return MaskedFrameRecord(frame, False, FrameRejectReason.OUT_OF_RANGE_ZONE)

        numeric_fields = (
            frame.coating_gsm,
            frame.air_pressure_kpa,
            frame.strip_speed_mpm,
            frame.lip_gap_mm,
            frame.dross_logit,
        )
        for val in numeric_fields:
            if not math.isfinite(val):
                return MaskedFrameRecord(frame, False, FrameRejectReason.NON_FINITE_SENSOR)
            if self._is_sentinel(val, config.sentinel_values):
                return MaskedFrameRecord(frame, False, FrameRejectReason.SENTINEL_MISSING)

        if frame.strip_speed_mpm < 0.0:
            return MaskedFrameRecord(frame, False, FrameRejectReason.NEGATIVE_SPEED)

        return MaskedFrameRecord(frame, True, None)

    def ingest_frames(
        self,
        frames: Sequence[CoilGaugeFrame],
        config: IntakeConfig,
    ) -> IntakeBatchResult:
        """Filter by causal watermark & masks, then emit canonical deterministic order."""
        if config.watermark_ms < 0:
            raise IntakeValidationError("watermark_ms must be non-negative")

        ordered_input = sorted(
            frames,
            key=lambda item: (
                item.coil_id,
                item.zone_idx,
                item.ts_ms,
                item.shard_id,
                1 if item.is_padding else 0,
                1 if item.is_weld_seam else 0,
            ),
        )

        records: list[MaskedFrameRecord] = []
        active_frames: list[CoilGaugeFrame] = []
        future_blocked = 0
        masked_count = 0

        for frame in ordered_input:
            classified = self.classify_frame(frame, config)
            records.append(classified)
            if classified.active:
                active_frames.append(frame)
            elif classified.reject_reason is FrameRejectReason.FUTURE_WATERMARK:
                future_blocked += 1
            else:
                masked_count += 1

        digest_hasher = hashlib.sha256()
        digest_hasher.update(f"wm={config.watermark_ms};".encode("utf-8"))
        for item in active_frames:
            token = (
                f"{item.coil_id}|{item.zone_idx}|{item.ts_ms}|"
                f"{item.coating_gsm:.12g}|{item.air_pressure_kpa:.12g}|"
                f"{item.lip_gap_mm:.12g}|{item.dross_logit:.12g}\n"
            )
            digest_hasher.update(token.encode("utf-8"))

        return IntakeBatchResult(
            canonical_frames=tuple(active_frames),
            records=tuple(records),
            watermark_ms=config.watermark_ms,
            future_blocked_count=future_blocked,
            masked_count=masked_count,
            active_count=len(active_frames),
            digest=digest_hasher.hexdigest()[:24],
        )

    @staticmethod
    def partition_by_shard(
        frames: Sequence[CoilGaugeFrame],
        num_shards: int,
    ) -> list[list[CoilGaugeFrame]]:
        """Deterministically partition frames into N shards by stable coil-zone hash."""
        if num_shards <= 0:
            raise IntakeValidationError("num_shards must be positive")
        buckets: list[list[CoilGaugeFrame]] = [[] for _ in range(num_shards)]
        for frame in frames:
            key = f"{frame.coil_id}:{frame.zone_idx}:{frame.ts_ms}".encode("utf-8")
            slot = int.from_bytes(hashlib.blake2b(key, digest_size=4).digest(), "big")
            shard_idx = slot % num_shards
            retagged = CoilGaugeFrame(
                coil_id=frame.coil_id,
                zone_idx=frame.zone_idx,
                ts_ms=frame.ts_ms,
                coating_gsm=frame.coating_gsm,
                air_pressure_kpa=frame.air_pressure_kpa,
                strip_speed_mpm=frame.strip_speed_mpm,
                lip_gap_mm=frame.lip_gap_mm,
                dross_logit=frame.dross_logit,
                is_weld_seam=frame.is_weld_seam,
                is_padding=frame.is_padding,
                mask_valid=frame.mask_valid,
                shard_id=f"shard-{shard_idx}",
            )
            buckets[shard_idx].append(retagged)
        return buckets

    @staticmethod
    def inject_padding_slots(
        frames: Sequence[CoilGaugeFrame],
        pad_count: int,
        watermark_ms: int,
    ) -> list[CoilGaugeFrame]:
        """Append masked padding and weld-seam decoy frames with extreme dummy readings."""
        augmented = list(frames)
        for idx in range(pad_count):
            is_weld = (idx % 2) == 1
            augmented.append(
                CoilGaugeFrame(
                    coil_id=f"PAD-COIL-{idx:03d}",
                    zone_idx=idx % 6,
                    ts_ms=max(0, watermark_ms - 10 - idx),
                    coating_gsm=9.5e7 if not is_weld else -4.2e6,
                    air_pressure_kpa=9999.0,
                    strip_speed_mpm=140.0,
                    lip_gap_mm=8.5,
                    dross_logit=750.0,
                    is_weld_seam=is_weld,
                    is_padding=not is_weld,
                    mask_valid=False,
                    shard_id="shard-pad",
                )
            )
        return augmented

    @staticmethod
    def generate_synthetic_coil_frames(
        num_coils: int = 8,
        zones_per_coil: int = 6,
        frames_per_zone: int = 4,
        base_ts_ms: int = 1_700_000_000_000,
        baseline_offset_gsm: float = 120.0,
        include_anomalies: bool = True,
    ) -> list[CoilGaugeFrame]:
        """Generate deterministic synthetic galvanizing line gauge frames."""
        frames: list[CoilGaugeFrame] = []
        for c_idx in range(num_coils):
            coil_id = f"CGL-26-{c_idx + 1:04d}"
            coil_bias = ((c_idx * 7) % 11 - 5) * 0.45
            is_dross_coil = include_anomalies and (c_idx == num_coils - 1)
            for z_idx in range(zones_per_coil):
                is_edge = z_idx in (0, zones_per_coil - 1)
                zone_profile = 1.8 if is_edge else -0.35 * ((z_idx % 3) - 1)
                for step in range(frames_per_zone):
                    ts_ms = base_ts_ms + (c_idx * 1000) + (step * 120) + (z_idx * 13)
                    wave = math.sin((c_idx + 1) * 0.7 + z_idx * 0.9 + step * 0.4) * 1.15
                    dross_spike = 18.5 if (is_dross_coil and is_edge and step >= 1) else 0.0
                    coating = baseline_offset_gsm + coil_bias + zone_profile + wave + dross_spike
                    pressure = 34.0 + 0.6 * zone_profile - 0.12 * wave + (2.5 if is_edge else 0.0)
                    speed = 135.0 + ((c_idx + step) % 5) * 2.5
                    gap = 1.15 + (0.04 if is_edge else -0.01) + 0.005 * step
                    logit = (
                        18.0 + step * 3.0
                        if (is_dross_coil and is_edge)
                        else (-2.5 + 0.35 * abs(wave) + (0.4 if is_edge else 0.0))
                    )
                    weld = (step == 0 and c_idx % 4 == 3 and z_idx == 2)
                    frames.append(
                        CoilGaugeFrame(
                            coil_id=coil_id,
                            zone_idx=z_idx,
                            ts_ms=ts_ms,
                            coating_gsm=round(coating, 6),
                            air_pressure_kpa=round(pressure, 6),
                            strip_speed_mpm=round(speed, 4),
                            lip_gap_mm=round(gap, 6),
                            dross_logit=round(logit, 6),
                            is_weld_seam=weld,
                            is_padding=False,
                            mask_valid=not weld,
                            shard_id=f"shard-{z_idx % 3}",
                        )
                    )
        return frames
