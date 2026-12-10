"""Top-level coordinator wiring all seven galvanizing reduction subpackages.

The coordinator is the single composition root for the reporting semantics required by
the split-batch line scenario:

* every committed shard is folded into a canonical order-invariant merged aggregate;
* split cohorts carry a system-side adjustment timing decision with the full basis in the
  receipt (wait / damped early move / canonical settle);
* all working state is rehydratable from the SQLite WAL store after a process restart;
* retraction rebuilds the authoritative offset from the remaining valid shards, so the
  corrected bias is exactly the reduction of the valid-only batch set;
* retries of commit and retract are idempotent and never re-apply an adjustment;
* the effective audit view is scoped to the active policy version, so discarded policy
  versions (``废版``) never mix into the current effective audit/offset.
"""

from __future__ import annotations

import json
import os
import tempfile
import threading
import time
from typing import Any, Sequence

from .adjustment_timing import (
    DECISION_APPLY_PROVISIONAL,
    DECISION_DEFER,
    DECISION_RECONCILE,
    DECISION_SETTLE,
    AdjustmentDecision,
    AdjustmentGroupRuntime,
    AdjustmentTimingGate,
    TimingPolicy,
)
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

GROUP_ID_ALIASES = (
    "group_id",
    "cohort_id",
    "batch_group_id",
    "whole_batch_id",
    "report_group_id",
    "coil_group_id",
    "group",
)
EXPECTED_COUNT_ALIASES = (
    "expected_batch_count",
    "expected_batches",
    "total_batches",
    "expected_shards",
    "batch_total",
    "total_batch_count",
    "expected_batch_total",
)
FINAL_FLAG_ALIASES = ("is_final", "final", "last_batch", "is_last_batch", "batch_complete", "complete")


class GalvanizingCoordinator:
    """Orchestrates intake, alignment, shard reduction, dross gating, parameter step, and WAL store."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._lock = threading.RLock()
        self._store = GalvPolicyStore(db_path=db_path)
        self._db_path = db_path
        self._intake = StripCoilIntakeService()
        self._aligner = ZincGaugeAligner()
        self._aggregator = AirKnifeShardAggregator()
        self._dross_gate = DrossAnomalyGate()
        self._parity_suite = CoatingParitySuite()
        self._timing_gate = AdjustmentTimingGate()

        active_policy = self._store.get_active_policy()
        self._stepper = CoatingParamStepper(policy_version=active_policy.version)
        self._committed_shards: dict[str, ShardAggregateBatch] = {}
        self._groups: dict[str, AdjustmentGroupRuntime] = {}
        self._group_merges: dict[str, ShardAggregateBatch] = {}
        self._merged_batch = self._empty_merged(active_policy.version)
        self._current_decision: AdjustmentDecision | None = None
        # Rebuild every in-memory aggregate from durable payloads so a restarted service has
        # exactly the same correction state as the live process.
        self._rehydrate_scope_locked(active_policy)

    @property
    def store(self) -> GalvPolicyStore:
        return self._store

    @property
    def timing_gate(self) -> AdjustmentTimingGate:
        return self._timing_gate

    @staticmethod
    def _align_config_from_policy(policy: GalvPolicyVersion) -> GaugeAlignConfig:
        return GaugeAlignConfig(
            policy_version=policy.version,
            target_gsm=policy.target_gsm,
            baseline_offset_gsm=policy.baseline_offset_gsm,
            pressure_nominal_kpa=policy.pressure_nominal_kpa,
            gap_nominal_mm=policy.gap_nominal_mm,
        )

    @staticmethod
    def _group_key(policy_version: int, group_id: str) -> str:
        return f"v{int(policy_version)}:{group_id}"

    def _empty_merged(self, policy_version: int) -> ShardAggregateBatch:
        return self._aggregator.reduce_frames(
            [], shard_id="active-merged", policy_version=policy_version
        )

    @staticmethod
    def _first_alias(kwargs: dict[str, Any], names: Sequence[str]) -> Any:
        for name in names:
            value = kwargs.get(name)
            if value is not None and str(value).strip() != "":
                return value
        return None

    def _resolve_group_id(
        self,
        explicit: str | None,
        aliases: dict[str, Any],
        active_frames: Sequence[CoilGaugeFrame],
        batch_id: str,
    ) -> str:
        candidate = explicit or self._first_alias(aliases, GROUP_ID_ALIASES)
        if candidate is not None:
            return str(candidate).strip()
        coil_ids = sorted({frame.coil_id for frame in active_frames if frame.coil_id})
        if len(coil_ids) == 1:
            # A single coil's data was split across reports: group the whole coil automatically.
            return f"coil:{coil_ids[0]}"
        return f"batch:{batch_id}"

    @staticmethod
    def _parse_timing_policy(timing_policy: Any) -> TimingPolicy:
        if timing_policy is None:
            return TimingPolicy()
        if isinstance(timing_policy, TimingPolicy):
            return timing_policy
        if isinstance(timing_policy, dict):
            return TimingPolicy.from_dict(timing_policy)
        raise ValueError("timing_policy must be an object or TimingPolicy")

    def _rehydrate_scope_locked(self, policy: GalvPolicyVersion) -> list[CoilShardCommit]:
        """Rebuild global + per-group canonical aggregates from effective durable shards."""
        rows = self._store.list_active_shards(policy_version=policy.version)
        self._committed_shards.clear()
        self._groups.clear()
        self._group_merges.clear()
        restored_batches: list[ShardAggregateBatch] = []

        for row in rows:  # store orders by committed_ts_ms, batch_id
            batch = ShardAggregateBatch.from_payload_json(row.payload_json)
            self._committed_shards[row.batch_id] = batch
            envelope: dict[str, Any] = {}
            try:
                envelope = json.loads(row.payload_json)
            except (json.JSONDecodeError, TypeError):
                envelope = {}
            group_id = str(envelope.get("group_id") or self._group_id_from_batch(batch, row.batch_id))
            expected = int(envelope.get("expected_batch_count", 0) or 0)
            is_final = bool(envelope.get("is_final", False))

            gk = self._group_key(policy.version, group_id)
            group = self._groups.get(gk)
            if group is None:
                meta = self._store.get_report_group(gk)
                if meta is not None:
                    expected = max(expected, int(meta.expected_batch_count))
                    is_final = is_final or bool(meta.is_final)
                group = AdjustmentGroupRuntime(
                    group_key=gk,
                    group_id=group_id,
                    policy_version=policy.version,
                    expected_batch_count=expected,
                    is_final=is_final,
                )
                self._groups[gk] = group
            group.mark_batch(row.batch_id, batch.shard_id)

            previous = self._group_merges.get(gk)
            group_merged = (
                batch
                if previous is None
                else self._aggregator.merge_batches(
                    [previous, batch], merged_shard_id=f"{gk}-merged", policy_version=policy.version
                )
            )
            self._group_merges[gk] = group_merged
            canonical = self._timing_gate.canonical_step(group_merged, policy)
            group.last_canonical_grad = {
                z: offset.last_clipped_grad for z, offset in canonical.zone_offsets.items()
            }
            restored_batches.append(batch)

        self._merged_batch = (
            self._aggregator.merge_batches(
                restored_batches, merged_shard_id="active-merged", policy_version=policy.version
            )
            if restored_batches
            else self._empty_merged(policy.version)
        )
        if restored_batches:
            global_canonical = self._timing_gate.canonical_step(self._merged_batch, policy)
            self._stepper.adopt_canonical_result(policy, global_canonical)
        self._current_decision = None
        return rows

    @staticmethod
    def _group_id_from_batch(batch: ShardAggregateBatch, batch_id: str) -> str:
        coil_ids = set()
        for acc in batch.zone_states.values():
            if acc.min_key is not None:
                coil_ids.add(acc.min_key[0])
        coil_ids.discard("")
        if len(coil_ids) == 1:
            return f"coil:{next(iter(coil_ids))}"
        return f"batch:{batch_id}"

    def _apply_decision_locked(
        self,
        policy: GalvPolicyVersion,
        group: AdjustmentGroupRuntime,
        group_merged: ShardAggregateBatch,
        decision: AdjustmentDecision,
    ) -> AdjustmentDecision:
        """Apply the gate decision to the actuator stepper and fill issued offsets."""
        if decision.decision in (DECISION_SETTLE, DECISION_RECONCILE):
            result = decision.param_step
            if result is None:
                result = self._timing_gate.canonical_step(group_merged, policy)
            self._stepper.adopt_canonical_result(policy, result)
            decision.param_step = result
            decision.issued_offsets = dict(result.zone_offsets)
            decision.applied = True
        elif decision.decision == DECISION_APPLY_PROVISIONAL:
            result = self._stepper.apply_damped_step(
                policy, group_merged, decision.damping_factor
            )
            decision.param_step = result
            decision.issued_offsets = dict(result.zone_offsets)
            decision.applied = True
        else:
            decision.param_step = None
            decision.issued_offsets = dict(self._stepper.snapshot().zone_offsets)
            decision.applied = False
        self._timing_gate.advance_baseline(group, decision)
        self._current_decision = decision
        return decision

    def _record_decision_locked(
        self,
        receipt_id: str,
        batch_id: str,
        decision: AdjustmentDecision,
        *,
        audit_event: str,
        audit_extra: dict[str, Any] | None = None,
        group_meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Atomically persist the decision receipt, cohort tracking row, and audit event."""
        decision_dict = decision.to_dict()
        audit_detail: dict[str, Any] = {
            "receipt_id": receipt_id,
            "group_key": decision.group_key,
            "decision": decision.decision,
            "reason_codes": list(decision.reason_codes),
            "adjustment_id": decision.adjustment_id,
            "coverage_ratio": decision.coverage_ratio,
        }
        if audit_extra:
            audit_detail.update(audit_extra)
        self._store.record_adjustment_outcome(
            receipt_id=receipt_id,
            batch_id=batch_id,
            group_key=decision.group_key,
            policy_version=decision.policy_version,
            decision=decision_dict,
            audit_event=audit_event,
            audit_detail=audit_detail,
            group_meta=group_meta,
        )
        return decision_dict

    def submit_coil_batch(
        self,
        batch_id: str,
        frames: Sequence[CoilGaugeFrame],
        watermark_ms: int,
        shard_id: str = "shard-0",
        expected_version: int | None = None,
        group_id: str | None = None,
        expected_batch_count: int | None = None,
        is_final: bool = False,
        timing_policy: TimingPolicy | dict[str, Any] | None = None,
        **aliases: Any,
    ) -> dict[str, Any]:
        """Run full galvanizing batch pipeline and atomically commit shard under active policy."""
        with self._lock:
            policy = self._store.get_active_policy()
            target_expected = policy.version if expected_version is None else int(expected_version)
            cfg_timing = self._parse_timing_policy(timing_policy)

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

            resolved_group_id = self._resolve_group_id(
                group_id, aliases, intake_res.canonical_frames, batch_id
            )
            expected_count = expected_batch_count
            if expected_count is None:
                alias_count = self._first_alias(aliases, EXPECTED_COUNT_ALIASES)
                expected_count = int(alias_count) if alias_count is not None else 0
            expected_count = max(0, int(expected_count or 0))
            final_flag = bool(is_final or self._first_alias(aliases, FINAL_FLAG_ALIASES) is True
                              or str(self._first_alias(aliases, FINAL_FLAG_ALIASES) or "").lower()
                              in ("1", "true", "yes"))

            now_ms = int(time.time() * 1000)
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
                        "shard_state": shard_agg.to_state_dict(),
                        "group_id": resolved_group_id,
                        "expected_batch_count": expected_count,
                        "is_final": final_flag,
                        "quarantined_coils": list(dross_report.quarantined_coils),
                        "future_blocked": intake_res.future_blocked_count,
                        "masked_count": intake_res.masked_count,
                    },
                    ensure_ascii=False,
                ),
                committed_ts_ms=now_ms,
            )
            outcome = self._store.commit_batch_shard(commit, expected_version=target_expected)

            base_response: dict[str, Any] = {
                "batch_id": batch_id,
                "policy_version": policy.version,
                "watermark_ms": watermark_ms,
                "active_count": intake_res.active_count,
                "future_blocked_count": intake_res.future_blocked_count,
                "masked_count": intake_res.masked_count,
                "quarantined_coils": list(dross_report.quarantined_coils),
                "shard_digest": shard_agg.digest,
            }

            if outcome.idempotent_replay:
                receipt = self._store.get_adjustment_receipt(f"receipt:{batch_id}")
                adjustment_dict = receipt.to_dict()["decision"] if receipt is not None else None
                return {
                    **base_response,
                    "applied": False,
                    "idempotent_replay": True,
                    "group_id": resolved_group_id,
                    "merged_digest": self._merged_batch.digest,
                    "zone_snapshots": {
                        str(z): snap.to_dict() for z, snap in self._merged_batch.snapshots().items()
                    },
                    "param_step": None,
                    "adjustment": adjustment_dict
                    or {
                        "decision": "replay",
                        "applied": False,
                        "idempotent_replay": True,
                        "reason_codes": ["idempotent_batch_replay"],
                        "group_id": resolved_group_id,
                    },
                    "adjustment_decision": (adjustment_dict or {}).get("decision", "replay"),
                    "decision_basis": (adjustment_dict or {}).get("decision_basis", {}),
                }

            # Newly applied commit: fold into global and per-group canonical state.
            self._committed_shards[batch_id] = shard_agg
            self._merged_batch = self._aggregator.merge_batches(
                [self._merged_batch, shard_agg],
                merged_shard_id="active-merged",
                policy_version=policy.version,
            )

            gk = self._group_key(policy.version, resolved_group_id)
            group = self._groups.get(gk)
            if group is None:
                meta = self._store.get_report_group(gk)
                group = AdjustmentGroupRuntime(
                    group_key=gk,
                    group_id=resolved_group_id,
                    policy_version=policy.version,
                    expected_batch_count=expected_count,
                    is_final=final_flag,
                )
                if meta is not None:
                    group.expected_batch_count = max(group.expected_batch_count, meta.expected_batch_count)
                    group.is_final = group.is_final or bool(meta.is_final)
                self._groups[gk] = group
            if expected_count > 0:
                group.expected_batch_count = max(group.expected_batch_count, expected_count)
            group.is_final = group.is_final or final_flag
            group.mark_batch(batch_id, shard_id)

            previous_group_merged = self._group_merges.get(gk)
            group_merged = (
                shard_agg
                if previous_group_merged is None
                else self._aggregator.merge_batches(
                    [previous_group_merged, shard_agg],
                    merged_shard_id=f"{gk}-merged",
                    policy_version=policy.version,
                )
            )
            self._group_merges[gk] = group_merged

            decision = self._timing_gate.evaluate(
                group,
                group_merged,
                policy,
                cfg_timing,
                watermark_ms=watermark_ms,
                committed_ts_ms=now_ms,
            )
            self._apply_decision_locked(policy, group, group_merged, decision)

            status_value = "settled" if decision.decision in (DECISION_SETTLE, DECISION_RECONCILE) else "open"
            audit_event = {
                DECISION_SETTLE: "ADJUSTMENT_SETTLE",
                DECISION_RECONCILE: "ADJUSTMENT_RECONCILE",
                DECISION_APPLY_PROVISIONAL: "ADJUSTMENT_PROVISIONAL",
                DECISION_DEFER: "ADJUSTMENT_DEFER",
            }.get(decision.decision, "ADJUSTMENT_DECISION")
            decision_dict = self._record_decision_locked(
                f"receipt:{batch_id}",
                batch_id,
                decision,
                audit_event=audit_event,
                group_meta={
                    "group_id": resolved_group_id,
                    "expected_batch_count": group.expected_batch_count,
                    "is_final": group.is_final,
                    "status": status_value,
                    "last_decision": decision.decision,
                    "basis": decision.basis,
                },
            )

            return {
                **base_response,
                "applied": True,
                "idempotent_replay": False,
                "group_id": resolved_group_id,
                "merged_digest": self._merged_batch.digest,
                "zone_snapshots": {
                    str(z): snap.to_dict() for z, snap in self._merged_batch.snapshots().items()
                },
                "param_step": decision.param_step.to_dict() if decision.param_step is not None else None,
                "adjustment": decision_dict,
                "adjustment_decision": decision.decision,
                "decision_basis": decision.basis,
            }

    def _rebuild_group_from_store_locked(
        self, policy_version: int, group_id: str
    ) -> tuple[AdjustmentGroupRuntime, ShardAggregateBatch]:
        """Rebuild one group's runtime + merged aggregate from durable effective shards."""
        gk = self._group_key(policy_version, group_id)
        rows = [
            row
            for row in self._store.list_active_shards(policy_version=policy_version)
            if self._row_group_id(row) == group_id
        ]
        group = AdjustmentGroupRuntime(group_key=gk, group_id=group_id, policy_version=policy_version)
        merged: ShardAggregateBatch | None = None
        for row in rows:
            batch = ShardAggregateBatch.from_payload_json(row.payload_json)
            group.mark_batch(row.batch_id, batch.shard_id)
            merged = batch if merged is None else self._aggregator.merge_batches(
                [merged, batch], merged_shard_id=f"{gk}-rebuild", policy_version=policy_version
            )
        if merged is None:
            merged = self._empty_merged(policy_version)
        return group, merged

    @staticmethod
    def _row_group_id(row: CoilShardCommit) -> str:
        try:
            envelope = json.loads(row.payload_json)
        except (json.JSONDecodeError, TypeError):
            return f"batch:{row.batch_id}"
        gid = envelope.get("group_id") if isinstance(envelope, dict) else None
        return str(gid) if gid else f"batch:{row.batch_id}"

    def retract_batch(
        self,
        batch_id: str,
        reason: str = "late-coil-retraction",
    ) -> dict[str, Any]:
        """Retract a committed shard and rebuild the corrected valid-only bias.

        Repeated retraction of the same ``batch_id`` returns the original reconciliation
        receipt without mutating state or appending duplicate correction events.
        """
        with self._lock:
            replay_receipt_id = f"receipt-retract:{batch_id}"
            prior = self._store.get_adjustment_receipt(replay_receipt_id)
            retracted_row = self._store.retract_shard(batch_id, reason=reason)

            if retracted_row.already_retracted and prior is not None:
                decision_dict = prior.to_dict()["decision"]
                return {
                    "batch_id": batch_id,
                    "retracted": True,
                    "idempotent_replay": True,
                    "policy_version": retracted_row.policy_version,
                    "active_policy_version": self._store.get_active_policy().version,
                    "remaining_active_count": self._merged_batch.total_active_count,
                    "merged_digest": self._merged_batch.digest,
                    "adjustment": decision_dict,
                    "adjustment_decision": decision_dict.get("decision", DECISION_RECONCILE),
                    "decision_basis": decision_dict.get("decision_basis", {}),
                }

            active_policy = self._store.get_active_policy()
            affected_version = retracted_row.policy_version
            group_id = self._row_group_id(retracted_row)

            # Rebuild the active scope from durable truth (also restores post-restart state).
            self._rehydrate_scope_locked(active_policy)

            group, group_merged = self._rebuild_group_from_store_locked(affected_version, group_id)
            affected_policy = self._store.get_policy_version(affected_version)
            decision = self._timing_gate.evaluate(
                group,
                group_merged,
                affected_policy,
                TimingPolicy(),
                force_decision=DECISION_RECONCILE,
                extra_reasons=("retraction_valid_only_rebuild",),
            )

            adopted_to_active = affected_version == active_policy.version
            if adopted_to_active:
                self._apply_decision_locked(active_policy, group, group_merged, decision)
            else:
                # The retracted shard belongs to a discarded/non-active policy version: it must
                # not move the active policy's actuator offset (version isolation).
                decision.issued_offsets = dict(self._stepper.snapshot().zone_offsets)
                decision.param_step = None
                decision.applied = False
                decision.reason_codes.append("inactive_policy_version_isolated")
                decision.basis["active_policy_version"] = active_policy.version
                self._current_decision = decision

            decision_dict = self._record_decision_locked(
                replay_receipt_id,
                batch_id,
                decision,
                audit_event="ADJUSTMENT_RECONCILE",
                audit_extra={"retraction_reason": reason, "affected_group": group.group_key},
                group_meta={
                    "group_id": group.group_id,
                    "expected_batch_count": group.expected_batch_count,
                    "is_final": group.is_final,
                    "status": "reconciled",
                    "last_decision": DECISION_RECONCILE,
                    "basis": decision.basis,
                },
            )

            return {
                "batch_id": batch_id,
                "retracted": True,
                "idempotent_replay": False,
                "policy_version": affected_version,
                "active_policy_version": active_policy.version,
                "remaining_active_count": self._merged_batch.total_active_count,
                "remaining_group_active_count": group_merged.total_active_count,
                "merged_digest": self._merged_batch.digest,
                "group_id": group_id,
                "adjustment": decision_dict,
                "adjustment_decision": decision.decision,
                "decision_basis": decision.basis,
            }

    def settle_cohort(
        self,
        group_id: str | None = None,
        batch_id: str | None = None,
        reason: str = "manual-settle",
        timing_policy: TimingPolicy | dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Force the canonical whole-valid-cohort adjustment for a group (quorum/manual)."""
        with self._lock:
            policy = self._store.get_active_policy()
            cfg = self._parse_timing_policy(timing_policy)

            target_group_id = group_id
            if target_group_id is None and batch_id is not None:
                row = self._find_shard_row(batch_id)
                if row is None:
                    raise KeyError(f"shard batch '{batch_id}' not found")
                target_group_id = self._row_group_id(row)
            if target_group_id is None:
                active_groups = self._store.list_report_groups(policy_version=policy.version)
                if active_groups:
                    target_group_id = active_groups[0].group_id
                else:
                    target_group_id = f"batch:{batch_id or 'active-merged'}"

            gk = self._group_key(policy.version, target_group_id)
            group, group_merged = self._rebuild_group_from_store_locked(policy.version, target_group_id)
            if gk in self._groups:
                live = self._groups[gk]
                group.expected_batch_count = live.expected_batch_count or group.expected_batch_count
                group.is_final = live.is_final or group.is_final

            decision = self._timing_gate.evaluate(
                group,
                group_merged,
                policy,
                cfg,
                force_decision=DECISION_SETTLE,
                extra_reasons=("manual_settle", reason),
                adjustment_id=f"adj-{gk}-manual-settle",
            )
            self._apply_decision_locked(policy, group, group_merged, decision)
            decision_dict = self._record_decision_locked(
                f"receipt-settle:{gk}",
                batch_id or f"settle-{target_group_id}",
                decision,
                audit_event="ADJUSTMENT_SETTLE",
                audit_extra={"settle_reason": reason},
                group_meta={
                    "group_id": target_group_id,
                    "expected_batch_count": group.expected_batch_count,
                    "is_final": True,
                    "status": "settled",
                    "last_decision": DECISION_SETTLE,
                    "basis": decision.basis,
                },
            )
            return {"group_key": gk, "settled": True, "adjustment": decision_dict}

    def _find_shard_row(self, batch_id: str) -> CoilShardCommit | None:
        # Store has no single-row getter; use the audit-independent shard listing across versions.
        for row in self._store.list_active_shards():
            if row.batch_id == batch_id:
                return row
        # Retracted batches are absent from active listing; query via a dedicated store path.
        return self._store.get_shard(batch_id)

    def publish_policy(
        self,
        policy: GalvPolicyVersion,
        expected_version: int,
    ) -> dict[str, Any]:
        """Switch to a new policy version and isolate stale parameter accumulators."""
        with self._lock:
            activated = self._store.publish_policy(policy, expected_version=expected_version)
            param_state = self._stepper.reset_for_policy(activated)
            self._rehydrate_scope_locked(activated)
            return {
                "active_policy": activated.to_dict(),
                "param_state": param_state.to_dict(),
                "current_adjustment": self._current_decision.to_dict() if self._current_decision else None,
            }

    def rollback_policy(
        self,
        target_version: int,
        expected_version: int | None = None,
        reason: str = "operator-rollback",
    ) -> dict[str, Any]:
        """Roll back active policy version and flush stale accumulators across modules."""
        with self._lock:
            current = self._store.get_active_policy()
            expected = current.version if expected_version is None else int(expected_version)
            rolled = self._store.rollback_policy(
                target_version=target_version,
                expected_version=expected,
                reason=reason,
            )
            param_state = self._stepper.reset_for_policy(rolled)
            self._rehydrate_scope_locked(rolled)
            return {
                "rolled_back_from": current.version,
                "active_policy": rolled.to_dict(),
                "param_state": param_state.to_dict(),
                "current_adjustment": self._current_decision.to_dict() if self._current_decision else None,
            }

    def get_policy_status(self) -> dict[str, Any]:
        with self._lock:
            active = self._store.get_active_policy()
            return {
                "active_policy": active.to_dict(),
                "available_versions": [p.version for p in self._store.list_policies()],
                "param_state": self._stepper.snapshot().to_dict(),
                "merged_state": self._merged_batch.to_dict(),
                "current_adjustment": self._current_decision.to_dict() if self._current_decision else None,
                "report_groups": [g.to_dict() for g in self._store.list_report_groups(policy_version=active.version)],
            }

    def get_adjustment_report(self, group_id: str | None = None, limit: int = 50) -> dict[str, Any]:
        with self._lock:
            active = self._store.get_active_policy()
            group_key = self._group_key(active.version, group_id) if group_id else None
            return {
                "active_policy_version": active.version,
                "groups": [
                    g.to_dict()
                    for g in self._store.list_report_groups(policy_version=active.version)
                    if group_key is None or g.group_key == group_key
                ],
                "receipts": [
                    r.to_dict()
                    for r in self._store.list_adjustment_receipts(group_key=group_key, limit=limit)
                ],
                "current_adjustment": self._current_decision.to_dict() if self._current_decision else None,
            }

    def get_audit_report(self, limit: int = 50) -> dict[str, Any]:
        with self._lock:
            active = self._store.get_active_policy()
            effective_shards = self._store.list_active_shards(policy_version=active.version)
            live_shards_any = self._store.list_active_shards()
            rows = self._store.list_audit_rows(limit=limit)
            effective_rows = self._store.list_audit_rows(limit=limit, policy_version=active.version)
            receipts = self._store.list_adjustment_receipts(limit=min(500, max(1, limit)))
            groups = self._store.list_report_groups(policy_version=active.version)
            policies = self._store.list_policies()
            return {
                "active_policy_version": active.version,
                "active_shard_count": len(effective_shards),
                "active_shards": [s.to_dict() for s in effective_shards],
                "effective_shards": [s.to_dict() for s in effective_shards],
                "cross_version_live_shards": [
                    s.to_dict() for s in live_shards_any if s.policy_version != active.version
                ],
                "discarded_policy_versions": [p.version for p in policies if not p.is_active],
                "audit_rows": [r.to_dict() for r in rows],
                "effective_audit_rows": [r.to_dict() for r in effective_rows],
                "adjustment_receipts": [r.to_dict() for r in receipts],
                "report_groups": [g.to_dict() for g in groups],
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
            "adjustment_decision": batch_summary["adjustment_decision"],
        }

    def run_fault_replay(self) -> dict[str, Any]:
        """Run five-regime parity plus concurrency, version switch, retraction, rollback replay."""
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
        drill = self.run_acceptance_drill()
        return {
            "mode": "fault-replay",
            "passed": parity.passed and fault.passed and drill["passed"],
            "parity": parity.to_dict(),
            "fault_replay": fault.to_dict(),
            "acceptance_drill": drill,
        }

    def run_benchmark(self, items: int = 480, batch_size: int = 48) -> dict[str, Any]:
        report = self._parity_suite.run_linear_memory_benchmark(
            num_items=items,
            batch_size=batch_size,
        )
        return {"mode": "bench", **report.to_dict()}

    def run_acceptance_drill(self) -> dict[str, Any]:
        """End-to-end acceptance drill for split parity, restart, retract, idempotency, audit."""
        checks: list[dict[str, Any]] = []

        def record(name: str, passed: bool, detail: dict[str, Any] | None = None) -> bool:
            checks.append({"check": name, "passed": bool(passed), "detail": detail or {}})
            return bool(passed)

        intake = self._intake
        agg = self._aggregator
        frames = intake.generate_synthetic_coil_frames(
            num_coils=1, zones_per_coil=4, frames_per_zone=4, include_anomalies=False
        )
        wm = max(f.ts_ms for f in frames) + 100
        cfg = IntakeConfig(watermark_ms=wm)
        canonical_frames = intake.ingest_frames(frames, cfg).canonical_frames
        whole = agg.reduce_frames(canonical_frames, "whole-drill", 1, 1.15)
        ref_step = CoatingParamStepper(policy_version=1)
        v1 = self._store.get_active_policy()
        ref_step.accumulate_shard(whole, v1)
        ref_result = ref_step.commit_step(v1)
        ref_offsets = {z: o.pressure_offset_kpa for z, o in ref_result.zone_offsets.items()}
        ref_gap = {z: o.gap_offset_mm for z, o in ref_result.zone_offsets.items()}

        def max_offset_delta(coord: GalvanizingCoordinator) -> float:
            state = coord.get_policy_status()["param_state"]["zone_offsets"]
            delta = 0.0
            for z, ref_p in ref_offsets.items():
                got = state.get(str(z)) or state.get(z)
                if got is None:
                    return float("inf")
                delta = max(delta, abs(got["pressure_offset_kpa"] - ref_p),
                            abs(got["gap_offset_mm"] - ref_gap[z]))
            return delta

        # --- Scenario 1: declared split plan, out-of-order concurrent arrival to quorum ---
        with tempfile.TemporaryDirectory(prefix="galv-drill-") as tmpdir:
            db_path = os.path.join(tmpdir, "drill.db")
            coord = GalvanizingCoordinator(db_path=db_path)
            slice_batches = [list(canonical_frames[i::4]) for i in range(4)]
            threads: list[threading.Thread] = []
            errors: list[BaseException] = []

            def worker(idx: int) -> None:
                try:
                    coord.submit_coil_batch(
                        batch_id=f"drill-split-{idx}",
                        frames=slice_batches[idx],
                        watermark_ms=wm,
                        shard_id=f"drill-shard-{idx}",
                        group_id="drill-coil-0001",
                        expected_batch_count=4,
                    )
                except BaseException as exc:  # pragma: no cover - drill diagnostics
                    errors.append(exc)

            for idx in (3, 1, 2, 0):  # deliberately scrambled start order
                threads.append(threading.Thread(target=worker, args=(idx,)))
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            concurrent_ok = not errors
            final_receipts = coord.get_adjustment_report(group_id="drill-coil-0001")
            last_decision = final_receipts["current_adjustment"]
            delta_quorum = max_offset_delta(coord)
            record(
                "concurrent_out_of_order_quorum_offset_matches_whole",
                concurrent_ok and last_decision is not None
                and last_decision["decision"] == DECISION_SETTLE and delta_quorum <= 1e-10,
                {"max_offset_delta": delta_quorum, "errors": [repr(e) for e in errors],
                 "decision": last_decision and last_decision["decision"]},
            )
            record(
                "receipt_carries_decision_basis",
                last_decision is not None
                and {"decision", "reason_codes", "coverage_ratio", "received_batches",
                     "expected_batches", "decision_basis"} <= set(last_decision.keys())
                and bool(last_decision["reason_codes"]),
                {"decision_basis": last_decision and last_decision["decision_basis"]},
            )

            # Retry a report: must be idempotent and return that batch's original receipt basis.
            stored_receipt = coord.store.get_adjustment_receipt("receipt:drill-split-3")
            stored_decision = stored_receipt.to_dict()["decision"] if stored_receipt else None
            replay = coord.submit_coil_batch(
                batch_id="drill-split-3", frames=slice_batches[3], watermark_ms=wm,
                shard_id="drill-shard-3", group_id="drill-coil-0001", expected_batch_count=4,
            )
            replay_delta = max_offset_delta(coord)
            record(
                "batch_retry_is_idempotent_no_duplicate_handling",
                replay["idempotent_replay"] and replay["applied"] is False
                and stored_decision is not None
                and replay["adjustment"]["adjustment_id"] == stored_decision["adjustment_id"]
                and replay["adjustment"]["decision"] == stored_decision["decision"]
                and replay_delta <= 1e-10,
                {"replay_decision": replay["adjustment"].get("decision"),
                 "stored_decision": stored_decision and stored_decision.get("decision"),
                 "after_replay_delta": replay_delta},
            )

            # --- Scenario 2: restart then retract a bad batch -> valid-only canonical offset ---
            coord.close()
            restarted = GalvanizingCoordinator(db_path=db_path)
            restart_count = restarted.get_policy_status()["merged_state"]["total_active_count"]
            record(
                "restart_rehydrates_committed_shards",
                restart_count == len(canonical_frames),
                {"restart_count": restart_count, "expected": len(canonical_frames)},
            )
            retract_rep = restarted.retract_batch("drill-split-2", reason="drill-bad-batch")
            valid_only_frames = [f for i in (0, 1, 3) for f in slice_batches[i]]
            valid_only = agg.reduce_frames(valid_only_frames, "valid-only", 1, 1.15)
            valid_step = CoatingParamStepper(policy_version=1)
            valid_step.accumulate_shard(valid_only, v1)
            valid_result = valid_step.commit_step(v1)
            valid_p = {z: o.pressure_offset_kpa for z, o in valid_result.zone_offsets.items()}
            valid_g = {z: o.gap_offset_mm for z, o in valid_result.zone_offsets.items()}
            status_after = restarted.get_policy_status()["param_state"]["zone_offsets"]
            retract_delta = 0.0
            for z, ref_p in valid_p.items():
                got = status_after.get(str(z)) or status_after.get(z)
                retract_delta = max(
                    retract_delta,
                    abs(got["pressure_offset_kpa"] - ref_p),
                    abs(got["gap_offset_mm"] - valid_g[z]),
                )
            record(
                "restart_then_retract_offset_matches_valid_only",
                retract_rep["remaining_active_count"] == valid_only.total_active_count
                and retract_rep["adjustment"]["decision"] == DECISION_RECONCILE
                and retract_delta <= 1e-10,
                {"retract_delta": retract_delta,
                 "remaining": retract_rep["remaining_active_count"],
                 "expected_remaining": valid_only.total_active_count},
            )
            # Retry retract -> no second correction.
            retract_again = restarted.retract_batch("drill-split-2", reason="drill-bad-batch")
            record(
                "retract_retry_is_idempotent",
                retract_again["idempotent_replay"] is True
                and retract_again["adjustment"]["adjustment_id"]
                == retract_rep["adjustment"]["adjustment_id"],
                {"second_retract": retract_again["idempotent_replay"]},
            )
            audit = restarted.get_audit_report(limit=100)
            record(
                "audit_effective_view_excludes_retracted",
                all(s["batch_id"] != "drill-split-2" for s in audit["active_shards"])
                and audit["active_shard_count"] == 3,
                {"active_batch_ids": [s["batch_id"] for s in audit["active_shards"]]},
            )
            restarted.close()

        # --- Scenario 3: policy rollback then retract must still correct the active scope ---
        rb_coord = GalvanizingCoordinator(":memory:")
        for idx in range(4):
            rb_coord.submit_coil_batch(
                batch_id=f"rb-split-{idx}", frames=slice_batches[idx], watermark_ms=wm,
                shard_id=f"rb-shard-{idx}", group_id="rb-coil", expected_batch_count=4,
            )
        v2 = GalvPolicyVersion(
            version=2, policy_name="drill-v2", target_gsm=125.0, baseline_offset_gsm=125.0,
            pressure_nominal_kpa=36.0, gap_nominal_mm=1.10, dross_z_threshold=2.2,
            step_lr=0.06, grad_clip=0.35, decay_factor=0.90, created_ts_ms=1_700_000_002_000,
        )
        rb_coord.publish_policy(v2, expected_version=1)
        # A v2-era shard exists while v2 is active; roll back to v1 afterwards.
        rb_coord.submit_coil_batch(
            batch_id="rb-v2-extra", frames=slice_batches[0], watermark_ms=wm,
            shard_id="rb-v2-shard", group_id="rb-coil-v2", expected_batch_count=1,
            expected_version=2,
        )
        rb_coord.rollback_policy(target_version=1, expected_version=2, reason="drill-rollback")
        rb_audit = rb_coord.get_audit_report(limit=100)
        discarded_clean = all(s["policy_version"] == 1 for s in rb_audit["active_shards"])
        rb_retract = rb_coord.retract_batch("rb-split-1", reason="drill-rollback-retract")
        rb_status = rb_coord.get_policy_status()
        rb_valid_frames = [f for i in (0, 2, 3) for f in slice_batches[i]]
        rb_valid = agg.reduce_frames(rb_valid_frames, "rb-valid", 1, 1.15)
        rb_step = CoatingParamStepper(policy_version=1)
        rb_step.accumulate_shard(rb_valid, v1)
        rb_ref = rb_step.commit_step(v1)
        rb_delta = 0.0
        rb_offsets = rb_status["param_state"]["zone_offsets"]
        for z, off in rb_ref.zone_offsets.items():
            got = rb_offsets.get(str(z)) or rb_offsets.get(z)
            rb_delta = max(rb_delta, abs(got["pressure_offset_kpa"] - off.pressure_offset_kpa),
                           abs(got["gap_offset_mm"] - off.gap_offset_mm))
        record(
            "rollback_scopes_away_discarded_version_and_retract_corrects",
            discarded_clean
            and 2 in rb_audit["discarded_policy_versions"]
            and rb_retract["adjustment"]["decision"] == DECISION_RECONCILE
            and rb_delta <= 1e-10,
            {"rb_delta": rb_delta,
             "active_shard_versions": sorted({s["policy_version"] for s in rb_audit["active_shards"]}),
             "discarded": rb_audit["discarded_policy_versions"]},
        )
        rb_coord.close()

        # --- Scenario 4: late batches -> system chooses damped early move or wait, with basis ---
        timing_coord = GalvanizingCoordinator(":memory:")
        permissive = TimingPolicy(
            min_coverage_ratio=0.5, stability_abs_tol=1e9, stability_rel_tol=1e9
        )
        early = timing_coord.submit_coil_batch(
            batch_id="timing-a", frames=slice_batches[0], watermark_ms=wm,
            shard_id="timing-s0", group_id="timing-coil", expected_batch_count=4,
            timing_policy=permissive,
        )
        second = timing_coord.submit_coil_batch(
            batch_id="timing-b", frames=slice_batches[1], watermark_ms=wm,
            shard_id="timing-s1", group_id="timing-coil", expected_batch_count=4,
            timing_policy=permissive,
        )
        early_decision = second["adjustment"]["decision"]
        early_basis = second["decision_basis"]
        record(
            "incomplete_cohort_allows_stabilized_early_adjustment_with_basis",
            early["adjustment"]["decision"] == DECISION_DEFER
            and early_decision == DECISION_APPLY_PROVISIONAL
            and 0.0 < early_basis["damping_factor"] <= 1.0
            and "coverage_threshold_met" in second["adjustment"]["reason_codes"]
            and second["param_step"] is not None,
            {"first": early["adjustment"]["decision"], "second": early_decision,
             "damping": early_basis["damping_factor"], "reasons": second["adjustment"]["reason_codes"]},
        )
        timing_coord.submit_coil_batch(
            batch_id="timing-c", frames=slice_batches[2], watermark_ms=wm,
            shard_id="timing-s2", group_id="timing-coil", expected_batch_count=4,
            timing_policy=permissive,
        )
        final_timing = timing_coord.submit_coil_batch(
            batch_id="timing-d", frames=slice_batches[3], watermark_ms=wm,
            shard_id="timing-s3", group_id="timing-coil", expected_batch_count=4,
            timing_policy=permissive,
        )
        timing_delta = max_offset_delta(timing_coord)
        record(
            "late_batches_complete_to_canonical_whole_offset",
            final_timing["adjustment"]["decision"] == DECISION_SETTLE and timing_delta <= 1e-10,
            {"timing_delta": timing_delta, "decision": final_timing["adjustment"]["decision"]},
        )
        timing_coord.close()

        wait_coord = GalvanizingCoordinator(":memory:")
        waited = wait_coord.submit_coil_batch(
            batch_id="wait-a", frames=slice_batches[0], watermark_ms=wm,
            shard_id="wait-s0", group_id="wait-coil", expected_batch_count=10,
        )
        wait_state = wait_coord.get_policy_status()["param_state"]["zone_offsets"]
        record(
            "severely_incomplete_cohort_defers_adjustment",
            waited["adjustment"]["decision"] == DECISION_DEFER
            and waited["adjustment"]["applied"] is False and wait_state == {},
            {"decision": waited["adjustment"]["decision"],
             "reasons": waited["adjustment"]["reason_codes"]},
        )
        wait_coord.close()

        passed = all(check["passed"] for check in checks)
        return {"mode": "acceptance-drill", "passed": passed, "checks": checks,
                "check_count": len(checks), "passed_count": sum(1 for c in checks if c["passed"])}

    def close(self) -> None:
        self._store.close()
