"""Deterministic adjustment-timing gate with explainable receipt evidence."""

from __future__ import annotations

import time
from typing import Sequence

from ..airknife_shard_agg.dto import ShardAggregateBatch
from ..coating_param_step.dto import ParamStepResult
from ..coating_param_step.facade import CoatingParamStepper
from ..galv_policy_store.dto import GalvPolicyVersion
from .dto import (
    DECISION_APPLY_PROVISIONAL,
    DECISION_DEFER,
    DECISION_RECONCILE,
    DECISION_SETTLE,
    REASON_COVERAGE_LOW,
    REASON_COVERAGE_MET,
    REASON_FINAL_FLAG,
    REASON_GRADIENT_STABLE,
    REASON_GRADIENT_UNSTABLE,
    REASON_QUORUM_REACHED,
    REASON_RETRACTION,
    REASON_SAMPLES_LOW,
    REASON_SAMPLES_MET,
    REASON_SELF_CONTAINED,
    AdjustmentDecision,
    AdjustmentGroupRuntime,
    TimingPolicy,
)


class AdjustmentTimingGate:
    """Decides wait / early damped move / canonical settle and records the basis.

    The gate is pure with respect to persistence and actuators: it reads the current canonical
    merged cohort state and returns an :class:`AdjustmentDecision`. The coordinator applies
    the decision to the parameter stepper and persists the receipt.
    """

    def canonical_step(
        self,
        merged: ShardAggregateBatch,
        policy: GalvPolicyVersion,
    ) -> ParamStepResult:
        """Compute the split-invariant whole-cohort offset with one canonical commit."""
        calculator = CoatingParamStepper(policy_version=policy.version)
        calculator.accumulate_shard(merged, policy)
        return calculator.commit_step(policy)

    @staticmethod
    def _canonical_gradients(
        merged: ShardAggregateBatch,
        policy: GalvPolicyVersion,
    ) -> tuple[dict[int, float], float]:
        grads: dict[int, float] = {}
        max_grad = 0.0
        for z_idx in sorted(merged.zone_states.keys()):
            acc = merged.zone_states[z_idx]
            if acc.count == 0:
                continue
            mean_gsm_err = acc.mean_gsm - policy.target_gsm
            clipped = CoatingParamStepper._clip(mean_gsm_err * 0.15, policy.grad_clip)
            grads[z_idx] = clipped
            max_grad = max(max_grad, abs(clipped))
        return grads, max_grad

    def _stability(
        self,
        grads: dict[int, float],
        previous: dict[int, float],
        policy_cfg: TimingPolicy,
    ) -> tuple[float, bool]:
        if not previous:
            return 0.0, True
        drift = 0.0
        for z_idx, grad in grads.items():
            drift = max(drift, abs(grad - previous.get(z_idx, 0.0)))
        scale = max(1e-9, max(abs(g) for g in grads.values()), max(abs(g) for g in previous.values()))
        relative = drift / scale
        stable = drift <= policy_cfg.stability_abs_tol or relative <= policy_cfg.stability_rel_tol
        return drift, stable

    def evaluate(
        self,
        group: AdjustmentGroupRuntime,
        merged: ShardAggregateBatch,
        policy: GalvPolicyVersion,
        timing: TimingPolicy | None = None,
        *,
        watermark_ms: int | None = None,
        committed_ts_ms: int | None = None,
        force_decision: str | None = None,
        extra_reasons: Sequence[str] = (),
        adjustment_id: str | None = None,
    ) -> AdjustmentDecision:
        """Build the timing decision for the group's current valid merged state."""
        cfg = timing or TimingPolicy()
        now_ms = int(time.time() * 1000) if committed_ts_ms is None else int(committed_ts_ms)
        canonical = self.canonical_step(merged, policy)
        grads, max_grad = self._canonical_gradients(merged, policy)
        drift, stable = self._stability(grads, group.last_canonical_grad, cfg)

        coverage = group.coverage_ratio()
        complete = group.is_complete()
        reasons: list[str] = list(extra_reasons)

        if force_decision == DECISION_RECONCILE:
            decision = DECISION_RECONCILE
            applied = True
            damping = 1.0
            reasons.append(REASON_RETRACTION if REASON_RETRACTION in extra_reasons else "forced_reconcile")
        elif force_decision == DECISION_SETTLE:
            decision = DECISION_SETTLE
            applied = True
            damping = 1.0
            reasons.extend(extra_reasons)
        elif complete:
            decision = DECISION_SETTLE
            applied = True
            damping = 1.0
            if group.expected_batch_count > 0 and group.received_batches >= group.expected_batch_count:
                reasons.append(REASON_QUORUM_REACHED)
            if group.is_final:
                reasons.append(REASON_FINAL_FLAG)
        elif group.expected_batch_count <= 0:
            # No split plan declared: this report stream is itself the complete whole batch.
            decision = DECISION_SETTLE
            applied = True
            damping = 1.0
            reasons.append(REASON_SELF_CONTAINED)
        else:
            coverage_ok = coverage is not None and coverage >= cfg.min_coverage_ratio
            samples_ok = merged.total_active_count >= cfg.min_active_samples
            if cfg.enable_provisional and coverage_ok and samples_ok and stable:
                coverage_value = coverage if coverage is not None else 0.0
                # More coverage + stable gradients => less damping (closer to full correction).
                damping = min(
                    cfg.max_damping,
                    cfg.min_damping + (cfg.max_damping - cfg.min_damping) * coverage_value,
                )
                decision = DECISION_APPLY_PROVISIONAL
                applied = True
                reasons.extend([REASON_COVERAGE_MET, REASON_SAMPLES_MET, REASON_GRADIENT_STABLE])
            else:
                damping = 0.0
                decision = DECISION_DEFER
                applied = False
                if not coverage_ok:
                    reasons.append(REASON_COVERAGE_LOW)
                if not samples_ok:
                    reasons.append(REASON_SAMPLES_LOW)
                if not stable:
                    reasons.append(REASON_GRADIENT_UNSTABLE)

        basis = {
            "timing_policy": cfg.to_dict(),
            "coverage_ratio": coverage,
            "coverage_threshold": cfg.min_coverage_ratio,
            "min_active_samples": cfg.min_active_samples,
            "gradient_drift": drift,
            "stability_abs_tol": cfg.stability_abs_tol,
            "stability_rel_tol": cfg.stability_rel_tol,
            "gradient_stable": stable,
            "max_abs_clipped_grad": max_grad,
            "damping_factor": damping,
            "watermark_ms": watermark_ms,
            "committed_ts_ms": now_ms,
            "trigger": decision,
            "evidence": {
                "received_batch_ids": list(group.batch_ids),
                "expected_batch_count": group.expected_batch_count,
                "is_final_flag": group.is_final,
                "active_sample_count": merged.total_active_count,
                "zone_count": len(merged.zone_states),
            },
        }

        adj_id = adjustment_id or f"adj-{group.group_key}-rev{group.revision}-{decision}"
        return AdjustmentDecision(
            group_key=group.group_key,
            group_id=group.group_id,
            policy_version=policy.version,
            decision=decision,
            applied=applied,
            adjustment_id=adj_id,
            revision=group.revision,
            reason_codes=reasons,
            received_batches=group.received_batches,
            expected_batches=group.expected_batch_count,
            coverage_ratio=coverage,
            is_complete=complete,
            active_sample_count=merged.total_active_count,
            max_abs_clipped_grad=max_grad,
            gradient_drift=drift,
            gradient_stable=stable,
            damping_factor=damping,
            watermark_ms=watermark_ms,
            committed_ts_ms=now_ms,
            basis=basis,
            canonical_offsets=dict(canonical.zone_offsets),
            param_step=canonical,
        )

    def advance_baseline(self, group: AdjustmentGroupRuntime, decision: AdjustmentDecision) -> None:
        """Remember the canonical gradient vector for the next stability comparison.

        The full decision basis is persisted in the adjustment receipt / report group tables;
        the runtime only keeps the scalar gradient baseline needed for the next decision so
        memory stays O(groups × zones) rather than retaining every receipt document.
        """
        grads, _ = self._canonical_gradients_from_decision(decision)
        group.last_canonical_grad = grads
        group.last_decision = decision.decision

    @staticmethod
    def _canonical_gradients_from_decision(
        decision: AdjustmentDecision,
    ) -> tuple[dict[int, float], float]:
        grads = {z: off.last_clipped_grad for z, off in decision.canonical_offsets.items()}
        return grads, max((abs(g) for g in grads.values()), default=0.0)
