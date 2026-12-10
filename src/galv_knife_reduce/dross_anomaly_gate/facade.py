"""Overflow-safe shifted-max dross weighting and edge over-coating coil quarantine."""

from __future__ import annotations

import math
from typing import Sequence

from ..airknife_shard_agg.dto import ShardAggregateBatch
from ..galv_policy_store.dto import GalvPolicyVersion
from ..strip_coil_intake.dto import CoilGaugeFrame
from .dto import CoilDrossAssessment, DrossGateReport, DrossVerdict


class DrossAnomalyGate:
    """Screens edge over-coating dross anomalies with overflow/underflow-safe weighting."""

    _EXP_UNDERFLOW_FLOOR = -700.0
    _ZERO_STD_EPS = 1e-12

    @classmethod
    def stable_masked_weights(
        cls,
        logits: Sequence[float],
        active_mask: Sequence[bool],
    ) -> list[float]:
        """Compute shifted-max normalized exponential weights with strict mask isolation."""
        if len(logits) != len(active_mask):
            raise ValueError("logits and active_mask lengths must match")
        if not logits:
            return []

        active_indices = [
            idx
            for idx, (score, is_active) in enumerate(zip(logits, active_mask))
            if is_active and math.isfinite(score)
        ]
        if not active_indices:
            return [0.0] * len(logits)

        max_logit = max(logits[idx] for idx in active_indices)
        unnorm: list[float] = [0.0] * len(logits)
        denom = 0.0
        comp = 0.0

        for idx in active_indices:
            shifted = logits[idx] - max_logit
            val = 0.0 if shifted < cls._EXP_UNDERFLOW_FLOOR else math.exp(shifted)
            unnorm[idx] = val
            s = denom + val
            bb = s - denom
            comp += (denom - (s - bb)) + (val - bb)
            denom = s

        total_denom = denom + comp
        if total_denom <= 0.0 or not math.isfinite(total_denom):
            uniform = 1.0 / len(active_indices)
            return [uniform if idx in active_indices else 0.0 for idx in range(len(logits))]

        return [val / total_denom for val in unnorm]

    def evaluate_coils(
        self,
        frames: Sequence[CoilGaugeFrame],
        shard_agg: ShardAggregateBatch,
        policy: GalvPolicyVersion,
    ) -> DrossGateReport:
        """Assess each coil using policy threshold, zone moments, and masked dross weights."""
        by_coil: dict[str, list[CoilGaugeFrame]] = {}
        for frame in frames:
            by_coil.setdefault(frame.coil_id, []).append(frame)

        assessments: dict[str, CoilDrossAssessment] = {}
        quarantined: list[str] = []
        clean: list[str] = []

        for coil_id in sorted(by_coil.keys()):
            coil_frames = sorted(by_coil[coil_id], key=lambda item: item.canonical_key())
            mask = [
                f.mask_valid
                and not f.is_padding
                and not f.is_weld_seam
                and math.isfinite(f.coating_gsm)
                and math.isfinite(f.dross_logit)
                for f in coil_frames
            ]
            active_count = sum(1 for flag in mask if flag)
            masked_count = len(mask) - active_count

            if active_count == 0:
                assessments[coil_id] = CoilDrossAssessment(
                    coil_id=coil_id,
                    policy_version=policy.version,
                    active_frame_count=0,
                    masked_frame_count=masked_count,
                    max_zone_zscore=0.0,
                    weighted_dross_excess_gsm=0.0,
                    peak_attention_weight=0.0,
                    verdict=DrossVerdict.NO_ACTIVE_DATA,
                    reason="all frames masked or inactive",
                )
                continue

            logits = [f.dross_logit for f in coil_frames]
            weights = self.stable_masked_weights(logits, mask)

            max_z = 0.0
            weighted_excess = 0.0
            comp_excess = 0.0
            peak_weight = 0.0
            max_active_logit = float("-inf")

            for frame, is_active, weight in zip(coil_frames, mask, weights):
                if not is_active:
                    continue
                if weight > peak_weight:
                    peak_weight = weight
                if frame.dross_logit > max_active_logit:
                    max_active_logit = frame.dross_logit

                zone_acc = shard_agg.zone_states.get(frame.zone_idx)
                if zone_acc is not None and zone_acc.count > 0:
                    std = math.sqrt(zone_acc.variance_gsm)
                    diff = frame.coating_gsm - zone_acc.mean_gsm
                    z_val = 0.0 if std <= self._ZERO_STD_EPS else abs(diff) / std
                else:
                    diff = frame.coating_gsm - policy.target_gsm
                    z_val = abs(diff) / max(1.0, policy.target_gsm * 0.05)

                if z_val > max_z:
                    max_z = z_val

                excess = max(0.0, frame.coating_gsm - policy.target_gsm)
                term = weight * excess
                s = weighted_excess + term
                bb = s - weighted_excess
                comp_excess += (weighted_excess - (s - bb)) + (term - bb)
                weighted_excess = s

            total_excess = weighted_excess + comp_excess
            trigger_z = max_z >= policy.dross_z_threshold
            trigger_excess = total_excess >= (policy.dross_z_threshold * 4.5) and max_active_logit >= 8.0

            if trigger_z or trigger_excess:
                verdict = DrossVerdict.QUARANTINED
                quarantined.append(coil_id)
                reason = (
                    f"dross edge anomaly: max_z={max_z:.3f} (thr={policy.dross_z_threshold:.2f}), "
                    f"weighted_excess={total_excess:.3f}gsm"
                )
            else:
                verdict = DrossVerdict.CLEAN
                clean.append(coil_id)
                reason = "within coating and dross tolerance"

            assessments[coil_id] = CoilDrossAssessment(
                coil_id=coil_id,
                policy_version=policy.version,
                active_frame_count=active_count,
                masked_frame_count=masked_count,
                max_zone_zscore=max_z,
                weighted_dross_excess_gsm=total_excess,
                peak_attention_weight=peak_weight,
                verdict=verdict,
                reason=reason,
            )

        return DrossGateReport(
            policy_version=policy.version,
            dross_z_threshold=policy.dross_z_threshold,
            total_coils=len(by_coil),
            quarantined_coils=tuple(quarantined),
            clean_coils=tuple(clean),
            assessments=assessments,
        )
