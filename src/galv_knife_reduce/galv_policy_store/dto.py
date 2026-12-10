"""Data transfer objects for SQLite WAL galvanizing policy and shard checkpoint store."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any


class OptimisticVersionConflictError(RuntimeError):
    """Raised when a batch commit or policy transition sees a stale expected version."""


class PolicyNotFoundError(KeyError):
    """Raised when a requested policy version does not exist in galv_policies."""


@dataclass(frozen=True)
class GalvPolicyVersion:
    """Versioned air-knife control and dross isolation policy snapshot."""

    version: int
    policy_name: str
    target_gsm: float
    baseline_offset_gsm: float
    pressure_nominal_kpa: float
    gap_nominal_mm: float
    dross_z_threshold: float
    step_lr: float
    grad_clip: float
    decay_factor: float
    created_ts_ms: int
    is_active: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "policy_name": self.policy_name,
            "target_gsm": self.target_gsm,
            "baseline_offset_gsm": self.baseline_offset_gsm,
            "pressure_nominal_kpa": self.pressure_nominal_kpa,
            "gap_nominal_mm": self.gap_nominal_mm,
            "dross_z_threshold": self.dross_z_threshold,
            "step_lr": self.step_lr,
            "grad_clip": self.grad_clip,
            "decay_factor": self.decay_factor,
            "created_ts_ms": self.created_ts_ms,
            "is_active": self.is_active,
        }


@dataclass(frozen=True)
class CoilShardCommit:
    """Idempotent committed shard batch record stored in coil_shards."""

    batch_id: str
    shard_id: str
    policy_version: int
    watermark_ms: int
    active_count: int
    quarantined_count: int
    digest: str
    payload_json: str
    retracted: bool = False
    committed_ts_ms: int = 0
    already_retracted: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "shard_id": self.shard_id,
            "policy_version": self.policy_version,
            "watermark_ms": self.watermark_ms,
            "active_count": self.active_count,
            "quarantined_count": self.quarantined_count,
            "digest": self.digest,
            "retracted": self.retracted,
            "committed_ts_ms": self.committed_ts_ms,
            "already_retracted": self.already_retracted,
        }


@dataclass(frozen=True)
class AuditRow:
    """Append-only audit entry stored in coating_audit_rows."""

    row_id: int
    event_type: str
    batch_id: str
    policy_version: int
    detail_json: str
    created_ts_ms: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "row_id": self.row_id,
            "event_type": self.event_type,
            "batch_id": self.batch_id,
            "policy_version": self.policy_version,
            "detail_json": self.detail_json,
            "created_ts_ms": self.created_ts_ms,
        }


@dataclass(frozen=True)
class CommitOutcome:
    """Result of an atomic batch shard commit with idempotency detection."""

    applied: bool
    idempotent_replay: bool
    policy_version: int
    batch_id: str
    commit: CoilShardCommit


@dataclass(frozen=True)
class ReportGroupRecord:
    """Durable tracking state for one logical split-batch reporting cohort."""

    group_key: str
    group_id: str
    policy_version: int
    expected_batch_count: int
    is_final: bool
    status: str
    last_decision: str
    basis_json: str
    created_ts_ms: int
    updated_ts_ms: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "group_key": self.group_key,
            "group_id": self.group_id,
            "policy_version": self.policy_version,
            "expected_batch_count": self.expected_batch_count,
            "is_final": self.is_final,
            "status": self.status,
            "last_decision": self.last_decision,
            "basis": json.loads(self.basis_json) if self.basis_json else {},
            "created_ts_ms": self.created_ts_ms,
            "updated_ts_ms": self.updated_ts_ms,
        }


@dataclass(frozen=True)
class AdjustmentReceiptRecord:
    """Persisted adjustment decision basis returned inside a batch/retract receipt."""

    receipt_id: str
    batch_id: str
    group_key: str
    policy_version: int
    decision_json: str
    created_ts_ms: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "batch_id": self.batch_id,
            "group_key": self.group_key,
            "policy_version": self.policy_version,
            "decision": json.loads(self.decision_json) if self.decision_json else {},
            "created_ts_ms": self.created_ts_ms,
        }
