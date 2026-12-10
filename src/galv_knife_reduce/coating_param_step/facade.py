"""Air-knife lip-gap and plenum pressure micro-batch accumulator with policy isolation."""

from __future__ import annotations

from ..airknife_shard_agg.dto import ShardAggregateBatch
from ..galv_policy_store.dto import GalvPolicyVersion
from .dto import (
    CoatingParamState,
    ParamStepResult,
    StalePolicyVersionError,
    ZoneParamOffset,
)


class CoatingParamStepper:
    """Accumulates zone coating errors across micro-batches with version-isolated resets."""

    def __init__(self, policy_version: int = 1) -> None:
        self._policy_version = policy_version
        self._zone_offsets: dict[int, ZoneParamOffset] = {}
        self._pending_count: dict[int, int] = {}
        self._pending_gsm_err: dict[int, tuple[float, float]] = {}
        self._pending_gap_err: dict[int, tuple[float, float]] = {}
        self._pending_micro_batches = 0
        self._total_committed_steps = 0
        self._isolation_resets = 0

    @staticmethod
    def _comp_add(total: float, comp: float, value: float) -> tuple[float, float]:
        s = total + value
        bb = s - total
        err = (total - (s - bb)) + (value - bb)
        return (s, comp + err)

    @staticmethod
    def _clip(value: float, limit: float) -> float:
        bound = abs(limit)
        if value > bound:
            return bound
        if value < -bound:
            return -bound
        return value

    def reset_for_policy(self, policy: GalvPolicyVersion) -> CoatingParamState:
        """Flush stale partial accumulators and offsets when switching or rolling back policy."""
        self._policy_version = policy.version
        self._zone_offsets.clear()
        self._pending_count.clear()
        self._pending_gsm_err.clear()
        self._pending_gap_err.clear()
        self._pending_micro_batches = 0
        self._isolation_resets += 1
        return self.snapshot()

    def accumulate_shard(
        self,
        batch: ShardAggregateBatch,
        policy: GalvPolicyVersion,
    ) -> int:
        """Fold one shard batch's weighted zone coating errors into pending accumulators."""
        if batch.policy_version != self._policy_version or policy.version != self._policy_version:
            raise StalePolicyVersionError(
                f"accumulator bound to policy v{self._policy_version}, "
                f"received batch v{batch.policy_version} / policy v{policy.version}"
            )
        added = 0
        for z_idx in sorted(batch.zone_states.keys()):
            acc = batch.zone_states[z_idx]
            if acc.count == 0:
                continue
            weighted_gsm_err = acc.count * (acc.mean_gsm - policy.target_gsm)
            weighted_gap_err = acc.count * acc.mean_gap_residual_mm

            prev_gsm, comp_gsm = self._pending_gsm_err.get(z_idx, (0.0, 0.0))
            self._pending_gsm_err[z_idx] = self._comp_add(prev_gsm, comp_gsm, weighted_gsm_err)

            prev_gap, comp_gap = self._pending_gap_err.get(z_idx, (0.0, 0.0))
            self._pending_gap_err[z_idx] = self._comp_add(prev_gap, comp_gap, weighted_gap_err)

            self._pending_count[z_idx] = self._pending_count.get(z_idx, 0) + acc.count
            added += acc.count

        if added > 0:
            self._pending_micro_batches += 1
        return added

    def commit_step(self, policy: GalvPolicyVersion) -> ParamStepResult:
        """Apply clipped, decayed air-knife parameter update from accumulated micro-batches."""
        if policy.version != self._policy_version:
            raise StalePolicyVersionError(
                f"commit policy v{policy.version} mismatches accumulator v{self._policy_version}"
            )

        committed_samples = sum(self._pending_count.values())
        applied_micro = self._pending_micro_batches
        max_abs_grad = 0.0

        if committed_samples > 0:
            for z_idx in sorted(self._pending_count.keys()):
                cnt = self._pending_count[z_idx]
                if cnt <= 0:
                    continue
                gsm_sum, gsm_comp = self._pending_gsm_err[z_idx]
                gap_sum, gap_comp = self._pending_gap_err[z_idx]

                mean_gsm_err = (gsm_sum + gsm_comp) / cnt
                mean_gap_err = (gap_sum + gap_comp) / cnt

                clipped_p_grad = self._clip(mean_gsm_err * 0.15, policy.grad_clip)
                clipped_g_grad = self._clip(mean_gap_err + mean_gsm_err * 0.01, policy.grad_clip)
                max_abs_grad = max(max_abs_grad, abs(clipped_p_grad))

                prev = self._zone_offsets.get(
                    z_idx,
                    ZoneParamOffset(
                        zone_idx=z_idx,
                        pressure_offset_kpa=0.0,
                        gap_offset_mm=0.0,
                        last_clipped_grad=0.0,
                        step_count=0,
                    ),
                )
                new_p = policy.decay_factor * prev.pressure_offset_kpa + policy.step_lr * clipped_p_grad
                new_g = policy.decay_factor * prev.gap_offset_mm - (
                    policy.step_lr * 0.05 * clipped_g_grad
                )
                self._zone_offsets[z_idx] = ZoneParamOffset(
                    zone_idx=z_idx,
                    pressure_offset_kpa=new_p,
                    gap_offset_mm=new_g,
                    last_clipped_grad=clipped_p_grad,
                    step_count=prev.step_count + 1,
                )

            self._total_committed_steps += 1
            self._pending_count.clear()
            self._pending_gsm_err.clear()
            self._pending_gap_err.clear()
            self._pending_micro_batches = 0

        return ParamStepResult(
            policy_version=self._policy_version,
            committed_samples=committed_samples,
            applied_micro_batches=applied_micro,
            max_abs_clipped_grad=max_abs_grad,
            zone_offsets=dict(sorted(self._zone_offsets.items())),
        )

    def adopt_canonical_result(
        self,
        policy: GalvPolicyVersion,
        result: ParamStepResult,
    ) -> CoatingParamState:
        """Adopt a split-invariant canonical whole-cohort step as the issued actuator setpoint.

        Used when a reporting group reaches quorum or a retraction rebuilds the valid-only
        cohort: the authoritative bias is the single reduction over every valid shard, so
        arrival order and split boundaries cannot leave the actuator offset drifting.
        """
        if policy.version != self._policy_version:
            raise StalePolicyVersionError(
                f"canonical adopt policy v{policy.version} mismatches accumulator v{self._policy_version}"
            )
        if result.policy_version != self._policy_version:
            raise StalePolicyVersionError(
                f"canonical result v{result.policy_version} mismatches accumulator v{self._policy_version}"
            )
        self._zone_offsets = dict(result.zone_offsets)
        self._pending_count.clear()
        self._pending_gsm_err.clear()
        self._pending_gap_err.clear()
        self._pending_micro_batches = 0
        return self.snapshot()

    def apply_damped_step(
        self,
        policy: GalvPolicyVersion,
        batch: ShardAggregateBatch,
        damping: float,
    ) -> ParamStepResult:
        """Issue one stability-damped provisional move toward the current canonical estimate.

        The gradient math matches :meth:`commit_step`; only the learning-rate gain is scaled
        by ``damping in (0, 1]`` so early moves before all late batches arrive stay smooth and
        cannot oscillate around the whole-cohort value.
        """
        if batch.policy_version != self._policy_version or policy.version != self._policy_version:
            raise StalePolicyVersionError(
                f"damped step bound to policy v{self._policy_version}, "
                f"received batch v{batch.policy_version} / policy v{policy.version}"
            )
        gain = min(1.0, max(0.0, float(damping)))
        committed_samples = 0
        max_abs_grad = 0.0
        for z_idx in sorted(batch.zone_states.keys()):
            acc = batch.zone_states[z_idx]
            if acc.count == 0:
                continue
            mean_gsm_err = acc.mean_gsm - policy.target_gsm
            mean_gap_err = acc.mean_gap_residual_mm
            clipped_p_grad = self._clip(mean_gsm_err * 0.15, policy.grad_clip)
            clipped_g_grad = self._clip(mean_gap_err + mean_gsm_err * 0.01, policy.grad_clip)
            max_abs_grad = max(max_abs_grad, abs(clipped_p_grad))
            committed_samples += acc.count

            prev = self._zone_offsets.get(
                z_idx,
                ZoneParamOffset(
                    zone_idx=z_idx,
                    pressure_offset_kpa=0.0,
                    gap_offset_mm=0.0,
                    last_clipped_grad=0.0,
                    step_count=0,
                ),
            )
            new_p = policy.decay_factor * prev.pressure_offset_kpa + policy.step_lr * gain * clipped_p_grad
            new_g = policy.decay_factor * prev.gap_offset_mm - (
                policy.step_lr * 0.05 * gain * clipped_g_grad
            )
            self._zone_offsets[z_idx] = ZoneParamOffset(
                zone_idx=z_idx,
                pressure_offset_kpa=new_p,
                gap_offset_mm=new_g,
                last_clipped_grad=clipped_p_grad,
                step_count=prev.step_count + 1,
            )
        if committed_samples > 0:
            self._total_committed_steps += 1
        self._pending_count.clear()
        self._pending_gsm_err.clear()
        self._pending_gap_err.clear()
        self._pending_micro_batches = 0
        return ParamStepResult(
            policy_version=self._policy_version,
            committed_samples=committed_samples,
            applied_micro_batches=1 if committed_samples > 0 else 0,
            max_abs_clipped_grad=max_abs_grad,
            zone_offsets=dict(sorted(self._zone_offsets.items())),
        )

    def snapshot(self) -> CoatingParamState:
        return CoatingParamState(
            policy_version=self._policy_version,
            total_committed_steps=self._total_committed_steps,
            pending_micro_batches=self._pending_micro_batches,
            pending_sample_count=sum(self._pending_count.values()),
            isolation_resets=self._isolation_resets,
            zone_offsets=dict(sorted(self._zone_offsets.items())),
        )
