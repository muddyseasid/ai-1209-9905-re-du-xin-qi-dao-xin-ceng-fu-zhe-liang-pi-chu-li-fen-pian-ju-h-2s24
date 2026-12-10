"""DTOs for the system-side air-knife adjustment timing gate and its receipt basis."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from ..coating_param_step.dto import ParamStepResult, ZoneParamOffset


# Decision vocabulary emitted in batch/retract receipts.
DECISION_SETTLE = "settle"
DECISION_RECONCILE = "reconcile"
DECISION_APPLY_PROVISIONAL = "apply_provisional"
DECISION_DEFER = "defer"
DECISION_REPLAY = "replay"

# Stable reason codes carried in the receipt basis (machine-readable evidence).
REASON_SELF_CONTAINED = "self_contained_batch"
REASON_QUORUM_REACHED = "declared_quorum_reached"
REASON_FINAL_FLAG = "final_batch_flag"
REASON_COVERAGE_MET = "coverage_threshold_met"
REASON_SAMPLES_MET = "minimum_samples_met"
REASON_GRADIENT_STABLE = "gradient_stable"
REASON_COVERAGE_LOW = "coverage_below_threshold"
REASON_SAMPLES_LOW = "insufficient_active_samples"
REASON_GRADIENT_UNSTABLE = "gradient_drift_above_tolerance"
REASON_RETRACTION = "retraction_valid_only_rebuild"
REASON_RESTART_REHYDRATE = "restart_rehydration"
REASON_POLICY_SCOPE = "policy_version_scope_rebuild"


@dataclass(frozen=True)
class TimingPolicy:
    """Thresholds governing when the line moves the air knife before a cohort is complete.

    The gate never blocks the final canonical adjustment once a cohort is complete or a
    retraction reconciliation is requested; these thresholds only trade correction latency
    against actuator oscillation for the early (provisional) path.
    """

    min_coverage_ratio: float = 0.5
    min_active_samples: int = 1
    min_damping: float = 0.35
    max_damping: float = 0.85
    stability_abs_tol: float = 0.05
    stability_rel_tol: float = 0.5
    enable_provisional: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "min_coverage_ratio": self.min_coverage_ratio,
            "min_active_samples": self.min_active_samples,
            "min_damping": self.min_damping,
            "max_damping": self.max_damping,
            "stability_abs_tol": self.stability_abs_tol,
            "stability_rel_tol": self.stability_rel_tol,
            "enable_provisional": self.enable_provisional,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> TimingPolicy:
        if not data:
            return cls()
        allowed = {f.name for f in cls.__dataclass_fields__.values()}  # type: ignore[attr-defined]
        kwargs: dict[str, Any] = {}
        for key in allowed:
            if key in data and data[key] is not None:
                kwargs[key] = data[key]
        policy = cls(**kwargs)
        # Defensive normalization so caller-supplied JSON cannot break the gate.
        object.__setattr__(policy, "min_coverage_ratio", min(1.0, max(0.0, float(policy.min_coverage_ratio))))
        object.__setattr__(policy, "min_damping", min(1.0, max(0.0, float(policy.min_damping))))
        object.__setattr__(policy, "max_damping", min(1.0, max(policy.min_damping, float(policy.max_damping))))
        object.__setattr__(policy, "min_active_samples", max(0, int(policy.min_active_samples)))
        return policy


@dataclass
class AdjustmentGroupRuntime:
    """In-memory mutable tracking state for one split-batch reporting cohort."""

    group_key: str
    group_id: str
    policy_version: int
    expected_batch_count: int = 0
    is_final: bool = False
    batch_ids: list[str] = field(default_factory=list)
    shard_batch_ids: dict[str, str] = field(default_factory=dict)
    revision: int = 0
    last_canonical_grad: dict[int, float] = field(default_factory=dict)
    last_decision: str = ""
    last_decision_basis: dict[str, Any] = field(default_factory=dict)

    @property
    def received_batches(self) -> int:
        return len(self.batch_ids)

    def coverage_ratio(self) -> float | None:
        if self.expected_batch_count <= 0:
            return None
        return min(1.0, self.received_batches / float(self.expected_batch_count))

    def is_complete(self) -> bool:
        if self.is_final:
            return True
        return self.expected_batch_count > 0 and self.received_batches >= self.expected_batch_count

    def mark_batch(self, batch_id: str, shard_id: str) -> None:
        if batch_id not in self.batch_ids:
            self.batch_ids.append(batch_id)
        self.shard_batch_ids[batch_id] = shard_id
        self.revision += 1


@dataclass
class AdjustmentDecision:
    """The system's timing decision plus the full evidence basis carried by a receipt."""

    group_key: str
    group_id: str
    policy_version: int
    decision: str
    applied: bool
    adjustment_id: str
    revision: int
    reason_codes: list[str]
    received_batches: int
    expected_batches: int
    coverage_ratio: float | None
    is_complete: bool
    active_sample_count: int
    max_abs_clipped_grad: float
    gradient_drift: float
    gradient_stable: bool
    damping_factor: float
    watermark_ms: int | None
    committed_ts_ms: int
    basis: dict[str, Any]
    canonical_offsets: dict[int, ZoneParamOffset] = field(default_factory=dict)
    issued_offsets: dict[int, ZoneParamOffset] | None = None
    param_step: ParamStepResult | None = None
    idempotent_replay: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "group_key": self.group_key,
            "group_id": self.group_id,
            "policy_version": self.policy_version,
            "decision": self.decision,
            "applied": self.applied,
            "adjustment_id": self.adjustment_id,
            "revision": self.revision,
            "reason_codes": list(self.reason_codes),
            "received_batches": self.received_batches,
            "expected_batches": self.expected_batches,
            "coverage_ratio": self.coverage_ratio,
            "is_complete": self.is_complete,
            "active_sample_count": self.active_sample_count,
            "max_abs_clipped_grad": round(self.max_abs_clipped_grad, 12),
            "gradient_drift": round(self.gradient_drift, 12),
            "gradient_stable": self.gradient_stable,
            "damping_factor": round(self.damping_factor, 6),
            "watermark_ms": self.watermark_ms,
            "committed_ts_ms": self.committed_ts_ms,
            "decision_basis": dict(self.basis),
            "basis": dict(self.basis),
            "canonical_zone_offsets": {
                str(z): off.to_dict() for z, off in sorted(self.canonical_offsets.items())
            },
            "zone_offsets": (
                {str(z): off.to_dict() for z, off in sorted(self.issued_offsets.items())}
                if self.issued_offsets is not None
                else {str(z): off.to_dict() for z, off in sorted(self.canonical_offsets.items())}
            ),
            "param_step": self.param_step.to_dict() if self.param_step is not None else None,
            "idempotent_replay": self.idempotent_replay,
        }
