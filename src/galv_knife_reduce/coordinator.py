"""Top-level coordinator wiring all seven galvanizing reduction subpackages."""

from __future__ import annotations

import json
import time
from typing import Any, Sequence

from .airknife_shard_agg.dto import ShardAggregateBatch
from .airknife_shard_agg.facade import AirKnifeShardAggregator
from .coating_param_step.facade import CoatingParamStepper
from .coating_parity_suite.facade import CoatingParitySuite
from .dross_anomaly_gate.facade import DrossAnomalyGate
from .galv_policy_store.dto import CoilShardCommit, GalvPolicyVersion
from .galv_policy_store.facade import GalvPolicyStore
from .strip_coil_intake.dto import CoilGaugeFrame, IntakeConfig
from .strip_coil_intake.facade import StripCoilIntakeService
from .zinc_gauge_align.dto import GaugeAlignConfig
from .zinc_gauge_align.facade import ZincGaugeAligner


class GalvanizingCoordinator:
    """Orchestrates intake, alignment, shard reduction, dross gating, parameter step, and WAL store."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._store = GalvPolicyStore(db_path=db_path)
        self._intake = StripCoilIntakeService()
        self._aligner = ZincGaugeAligner()
        self._aggregator = AirKnifeShardAggregator()
        self._dross_gate = DrossAnomalyGate()
        self._parity_suite = CoatingParitySuite()

        active_policy = self._store.get_active_policy()
        self._stepper = CoatingParamStepper(policy_version=active_policy.version)
        self._committed_shards: dict[str, ShardAggregateBatch] = {}
        self._merged_batch = self._aggregator.reduce_frames(
            [],
            shard_id="active-merged",
            policy_version=active_policy.version,
        )

    @property
    def store(self) -> GalvPolicyStore:
        return self._store

    @staticmethod
    def _align_config_from_policy(policy: GalvPolicyVersion) -> GaugeAlignConfig:
        return GaugeAlignConfig(
            policy_version=policy.version,
            target_gsm=policy.target_gsm,
            baseline_offset_gsm=policy.baseline_offset_gsm,
            pressure_nominal_kpa=policy.pressure_nominal_kpa,
            gap_nominal_mm=policy.gap_nominal_mm,
        )

    def submit_coil_batch(
        self,
        batch_id: str,
        frames: Sequence[CoilGaugeFrame],
        watermark_ms: int,
        shard_id: str = "shard-0",
        expected_version: int | None = None,
    ) -> dict[str, Any]:
        """Run full galvanizing batch pipeline and atomically commit shard under active policy."""
        policy = self._store.get_active_policy()
        target_expected = policy.version if expected_version is None else int(expected_version)

        intake_res = self._intake.ingest_frames(frames, IntakeConfig(watermark_ms=watermark_ms))
        align_cfg = self._align_config_from_policy(policy)
        align_res = self._aligner.align_frames(intake_res.canonical_frames, align_cfg)

        shard_agg = self._aggregator.reduce_aligned_points(
            align_res.points,
            shard_id=shard_id,
            policy_version=policy.version,
            pressure_nominal_kpa=policy.pressure_nominal_kpa,
        )
        dross_report = self._dross_gate.evaluate_coils(
            intake_res.canonical_frames,
            shard_agg,
            policy,
        )

        commit = CoilShardCommit(
            batch_id=batch_id,
            shard_id=shard_id,
            policy_version=policy.version,
            watermark_ms=watermark_ms,
            active_count=shard_agg.total_active_count,
            quarantined_count=len(dross_report.quarantined_coils),
            digest=shard_agg.digest,
            payload_json=json.dumps(
                {
                    "shard": shard_agg.to_dict(),
                    "quarantined_coils": list(dross_report.quarantined_coils),
                    "future_blocked": intake_res.future_blocked_count,
                    "masked_count": intake_res.masked_count,
                }
            ),
            committed_ts_ms=int(time.time() * 1000),
        )
        outcome = self._store.commit_batch_shard(commit, expected_version=target_expected)

        step_result_dict: dict[str, Any] | None = None
        if outcome.applied:
            self._committed_shards[batch_id] = shard_agg
            self._merged_batch = self._aggregator.merge_batches(
                [self._merged_batch, shard_agg],
                merged_shard_id="active-merged",
                policy_version=policy.version,
            )
            self._stepper.accumulate_shard(shard_agg, policy)
            step_result_dict = self._stepper.commit_step(policy).to_dict()

        return {
            "batch_id": batch_id,
            "applied": outcome.applied,
            "idempotent_replay": outcome.idempotent_replay,
            "policy_version": policy.version,
            "watermark_ms": watermark_ms,
            "active_count": intake_res.active_count,
            "future_blocked_count": intake_res.future_blocked_count,
            "masked_count": intake_res.masked_count,
            "quarantined_coils": list(dross_report.quarantined_coils),
            "shard_digest": shard_agg.digest,
            "merged_digest": self._merged_batch.digest,
            "zone_snapshots": {
                str(z): snap.to_dict() for z, snap in self._merged_batch.snapshots().items()
            },
            "param_step": step_result_dict,
        }

    def retract_batch(
        self,
        batch_id: str,
        reason: str = "late-coil-retraction",
    ) -> dict[str, Any]:
        """Retract a committed shard in WAL store and remove its exact aggregate contribution."""
        retracted_row = self._store.retract_shard(batch_id, reason=reason)
        removed_shard = self._committed_shards.pop(batch_id, None)
        if removed_shard is not None and removed_shard.policy_version == self._merged_batch.policy_version:
            self._merged_batch = self._aggregator.retract_batch(
                self._merged_batch,
                removed_shard,
                merged_shard_id="active-merged",
            )
        return {
            "batch_id": batch_id,
            "retracted": retracted_row.retracted,
            "policy_version": retracted_row.policy_version,
            "remaining_active_count": self._merged_batch.total_active_count,
            "merged_digest": self._merged_batch.digest,
        }

    def publish_policy(
        self,
        policy: GalvPolicyVersion,
        expected_version: int,
    ) -> dict[str, Any]:
        """Switch to a new policy version and isolate stale parameter accumulators."""
        activated = self._store.publish_policy(policy, expected_version=expected_version)
        param_state = self._stepper.reset_for_policy(activated)
        self._committed_shards.clear()
        self._merged_batch = self._aggregator.reduce_frames(
            [],
            shard_id="active-merged",
            policy_version=activated.version,
        )
        return {
            "active_policy": activated.to_dict(),
            "param_state": param_state.to_dict(),
        }

    def rollback_policy(
        self,
        target_version: int,
        expected_version: int | None = None,
        reason: str = "operator-rollback",
    ) -> dict[str, Any]:
        """Roll back active policy version and flush stale accumulators across modules."""
        current = self._store.get_active_policy()
        expected = current.version if expected_version is None else int(expected_version)
        rolled = self._store.rollback_policy(
            target_version=target_version,
            expected_version=expected,
            reason=reason,
        )
        param_state = self._stepper.reset_for_policy(rolled)
        self._committed_shards.clear()
        self._merged_batch = self._aggregator.reduce_frames(
            [],
            shard_id="active-merged",
            policy_version=rolled.version,
        )
        return {
            "rolled_back_from": current.version,
            "active_policy": rolled.to_dict(),
            "param_state": param_state.to_dict(),
        }

    def get_policy_status(self) -> dict[str, Any]:
        active = self._store.get_active_policy()
        return {
            "active_policy": active.to_dict(),
            "available_versions": [p.version for p in self._store.list_policies()],
            "param_state": self._stepper.snapshot().to_dict(),
            "merged_state": self._merged_batch.to_dict(),
        }

    def get_audit_report(self, limit: int = 50) -> dict[str, Any]:
        active = self._store.get_active_policy()
        shards = self._store.list_active_shards()
        rows = self._store.list_audit_rows(limit=limit)
        return {
            "active_policy_version": active.version,
            "active_shard_count": len(shards),
            "active_shards": [s.to_dict() for s in shards],
            "audit_rows": [r.to_dict() for r in rows],
        }

    def run_demo(self) -> dict[str, Any]:
        """Execute full synthetic galvanizing pipeline and five-regime parity verification."""
        frames = self._intake.generate_synthetic_coil_frames(
            num_coils=6,
            zones_per_coil=6,
            frames_per_zone=4,
            include_anomalies=True,
        )
        watermark_ms = max(f.ts_ms for f in frames) - 50
        batch_summary = self.submit_coil_batch(
            batch_id="demo-cgl-batch-001",
            frames=frames,
            watermark_ms=watermark_ms,
            shard_id="shard-demo",
        )
        policy = self._store.get_active_policy()
        parity = self._parity_suite.verify_five_regime_parity(
            frames=frames,
            policy=policy,
            watermark_ms=watermark_ms,
        )
        return {
            "mode": "demo",
            "active_policy_version": policy.version,
            "watermark_ms": watermark_ms,
            "active_count": batch_summary["active_count"],
            "future_blocked_count": batch_summary["future_blocked_count"],
            "masked_count": batch_summary["masked_count"],
            "quarantined_coils": batch_summary["quarantined_coils"],
            "checkpoint_digest": batch_summary["merged_digest"],
            "parity_passed": parity.passed,
            "parity_max_delta": parity.overall_max_delta,
            "zone_count": len(batch_summary["zone_snapshots"]),
        }

    def run_fault_replay(self) -> dict[str, Any]:
        """Run five-regime parity plus concurrent version switch, retraction, and rollback replay."""
        frames = self._intake.generate_synthetic_coil_frames(
            num_coils=8,
            zones_per_coil=6,
            frames_per_zone=4,
            include_anomalies=True,
        )
        watermark_ms = max(f.ts_ms for f in frames) + 100
        policy = self._store.get_active_policy()
        parity = self._parity_suite.verify_five_regime_parity(
            frames=frames,
            policy=policy,
            watermark_ms=watermark_ms,
        )
        fault = self._parity_suite.run_fault_replay(frames=frames, watermark_ms=watermark_ms)
        return {
            "mode": "fault-replay",
            "passed": parity.passed and fault.passed,
            "parity": parity.to_dict(),
            "fault_replay": fault.to_dict(),
        }

    def run_benchmark(self, items: int = 480, batch_size: int = 48) -> dict[str, Any]:
        report = self._parity_suite.run_linear_memory_benchmark(
            num_items=items,
            batch_size=batch_size,
        )
        return {"mode": "bench", **report.to_dict()}

    def close(self) -> None:
        self._store.close()
