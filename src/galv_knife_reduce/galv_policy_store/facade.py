"""SQLite WAL policy, shard commit, retraction, and rollback store."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from contextlib import contextmanager
from dataclasses import replace
from typing import Iterator

from .dto import (
    AdjustmentReceiptRecord,
    AuditRow,
    CoilShardCommit,
    CommitOutcome,
    GalvPolicyVersion,
    OptimisticVersionConflictError,
    PolicyNotFoundError,
    ReportGroupRecord,
)


class GalvPolicyStore:
    """Transactional SQLite WAL store with BEGIN IMMEDIATE optimistic locking."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._db_path = db_path
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            db_path, timeout=10.0, isolation_level=None, check_same_thread=False
        )
        self._conn.row_factory = sqlite3.Row
        self._init_pragmas_and_schema()
        self.bootstrap_default_policy()

    def _init_pragmas_and_schema(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA foreign_keys = ON;")
            if self._db_path != ":memory:":
                self._conn.execute("PRAGMA journal_mode = WAL;")
                self._conn.execute("PRAGMA synchronous = NORMAL;")
            self._conn.executescript(
                "CREATE TABLE IF NOT EXISTS galv_policies ("
                "version INTEGER PRIMARY KEY, policy_name TEXT NOT NULL, target_gsm REAL NOT NULL, "
                "baseline_offset_gsm REAL NOT NULL, pressure_nominal_kpa REAL NOT NULL, "
                "gap_nominal_mm REAL NOT NULL, dross_z_threshold REAL NOT NULL, "
                "step_lr REAL NOT NULL, grad_clip REAL NOT NULL, decay_factor REAL NOT NULL, "
                "created_ts_ms INTEGER NOT NULL, is_active INTEGER NOT NULL DEFAULT 0);"
                "CREATE TABLE IF NOT EXISTS coil_shards ("
                "batch_id TEXT PRIMARY KEY, shard_id TEXT NOT NULL, policy_version INTEGER NOT NULL, "
                "watermark_ms INTEGER NOT NULL, active_count INTEGER NOT NULL, "
                "quarantined_count INTEGER NOT NULL, digest TEXT NOT NULL, payload_json TEXT NOT NULL, "
                "retracted INTEGER NOT NULL DEFAULT 0, committed_ts_ms INTEGER NOT NULL, "
                "FOREIGN KEY(policy_version) REFERENCES galv_policies(version));"
                "CREATE TABLE IF NOT EXISTS coating_audit_rows ("
                "row_id INTEGER PRIMARY KEY AUTOINCREMENT, event_type TEXT NOT NULL, "
                "batch_id TEXT NOT NULL, policy_version INTEGER NOT NULL, "
                "detail_json TEXT NOT NULL, created_ts_ms INTEGER NOT NULL);"
                "CREATE TABLE IF NOT EXISTS report_groups ("
                "group_key TEXT PRIMARY KEY, group_id TEXT NOT NULL, "
                "policy_version INTEGER NOT NULL, expected_batch_count INTEGER NOT NULL DEFAULT 0, "
                "is_final INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'open', "
                "last_decision TEXT NOT NULL DEFAULT '', basis_json TEXT NOT NULL DEFAULT '{}', "
                "created_ts_ms INTEGER NOT NULL, updated_ts_ms INTEGER NOT NULL);"
                "CREATE TABLE IF NOT EXISTS adjustment_receipts ("
                "receipt_id TEXT PRIMARY KEY, batch_id TEXT NOT NULL, group_key TEXT NOT NULL, "
                "policy_version INTEGER NOT NULL, decision_json TEXT NOT NULL, "
                "created_ts_ms INTEGER NOT NULL);"
                "CREATE INDEX IF NOT EXISTS idx_audit_policy ON coating_audit_rows(policy_version, row_id);"
                "CREATE INDEX IF NOT EXISTS idx_receipts_group ON adjustment_receipts(group_key);"
            )

    @contextmanager
    def _immediate_tx(self) -> Iterator[sqlite3.Cursor]:
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE;")
            try:
                yield cur
            except Exception:
                cur.execute("ROLLBACK;")
                raise
            else:
                cur.execute("COMMIT;")

    @staticmethod
    def _row_to_policy(row: sqlite3.Row) -> GalvPolicyVersion:
        return GalvPolicyVersion(
            version=int(row["version"]),
            policy_name=str(row["policy_name"]),
            target_gsm=float(row["target_gsm"]),
            baseline_offset_gsm=float(row["baseline_offset_gsm"]),
            pressure_nominal_kpa=float(row["pressure_nominal_kpa"]),
            gap_nominal_mm=float(row["gap_nominal_mm"]),
            dross_z_threshold=float(row["dross_z_threshold"]),
            step_lr=float(row["step_lr"]),
            grad_clip=float(row["grad_clip"]),
            decay_factor=float(row["decay_factor"]),
            created_ts_ms=int(row["created_ts_ms"]),
            is_active=bool(row["is_active"]),
        )

    @staticmethod
    def _row_to_shard(row: sqlite3.Row) -> CoilShardCommit:
        return CoilShardCommit(
            batch_id=str(row["batch_id"]),
            shard_id=str(row["shard_id"]),
            policy_version=int(row["policy_version"]),
            watermark_ms=int(row["watermark_ms"]),
            active_count=int(row["active_count"]),
            quarantined_count=int(row["quarantined_count"]),
            digest=str(row["digest"]),
            payload_json=str(row["payload_json"]),
            retracted=bool(row["retracted"]),
            committed_ts_ms=int(row["committed_ts_ms"]),
        )

    @staticmethod
    def _append_audit(
        cur: sqlite3.Cursor,
        event_type: str,
        batch_id: str,
        policy_version: int,
        detail: dict[str, object],
        ts_ms: int,
    ) -> None:
        cur.execute(
            "INSERT INTO coating_audit_rows "
            "(event_type, batch_id, policy_version, detail_json, created_ts_ms) "
            "VALUES (?, ?, ?, ?, ?);",
            (event_type, batch_id, policy_version, json.dumps(detail), ts_ms),
        )

    def bootstrap_default_policy(self) -> GalvPolicyVersion:
        with self._immediate_tx() as cur:
            row = cur.execute("SELECT * FROM galv_policies WHERE is_active = 1 LIMIT 1;").fetchone()
            if row is not None:
                return self._row_to_policy(row)
            now_ms = int(time.time() * 1000)
            cur.execute(
                "INSERT INTO galv_policies VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1);",
                (1, "gi-z120-standard", 120.0, 120.0, 34.0, 1.15, 2.75, 0.08, 0.45, 0.92, now_ms),
            )
            self._append_audit(cur, "POLICY_BOOTSTRAP", "bootstrap", 1, {"policy_name": "gi-z120-standard"}, now_ms)
            return self._row_to_policy(cur.execute("SELECT * FROM galv_policies WHERE version = 1;").fetchone())

    def get_active_policy(self) -> GalvPolicyVersion:
        with self._lock:
            row = self._conn.execute("SELECT * FROM galv_policies WHERE is_active = 1 LIMIT 1;").fetchone()
            if row is None:
                raise PolicyNotFoundError("no active galvanizing policy found")
            return self._row_to_policy(row)

    def get_policy_version(self, version: int) -> GalvPolicyVersion:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM galv_policies WHERE version = ?;", (int(version),)
            ).fetchone()
            if row is None:
                raise PolicyNotFoundError(f"policy version {version} not found")
            return self._row_to_policy(row)

    def get_shard(self, batch_id: str) -> CoilShardCommit | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM coil_shards WHERE batch_id = ?;", (batch_id,)
            ).fetchone()
            return self._row_to_shard(row) if row is not None else None

    def list_policies(self) -> list[GalvPolicyVersion]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM galv_policies ORDER BY version ASC;").fetchall()
            return [self._row_to_policy(r) for r in rows]

    def publish_policy(self, policy: GalvPolicyVersion, expected_version: int) -> GalvPolicyVersion:
        """Atomically activate a new policy version if active version matches expected."""
        with self._immediate_tx() as cur:
            active = cur.execute("SELECT version FROM galv_policies WHERE is_active = 1 LIMIT 1;").fetchone()
            current_ver = int(active["version"]) if active is not None else 0
            if current_ver != expected_version:
                raise OptimisticVersionConflictError(
                    f"policy version conflict: expected {expected_version}, active {current_ver}"
                )
            if policy.version <= current_ver:
                raise ValueError(f"new policy version {policy.version} must exceed {current_ver}")
            cur.execute("UPDATE galv_policies SET is_active = 0 WHERE is_active = 1;")
            cur.execute(
                "INSERT INTO galv_policies VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1);",
                (
                    policy.version, policy.policy_name, policy.target_gsm, policy.baseline_offset_gsm,
                    policy.pressure_nominal_kpa, policy.gap_nominal_mm, policy.dross_z_threshold,
                    policy.step_lr, policy.grad_clip, policy.decay_factor, policy.created_ts_ms,
                ),
            )
            self._append_audit(
                cur, "POLICY_SWITCH", f"policy-v{policy.version}", policy.version,
                {"from_version": current_ver, "policy_name": policy.policy_name}, policy.created_ts_ms,
            )
            row = cur.execute("SELECT * FROM galv_policies WHERE version = ?;", (policy.version,)).fetchone()
            return self._row_to_policy(row)

    def rollback_policy(
        self,
        target_version: int,
        expected_version: int,
        reason: str = "operator-rollback",
        ts_ms: int | None = None,
    ) -> GalvPolicyVersion:
        """Roll back active policy to an earlier version under optimistic lock."""
        now_ms = int(time.time() * 1000) if ts_ms is None else ts_ms
        with self._immediate_tx() as cur:
            active = cur.execute("SELECT version FROM galv_policies WHERE is_active = 1 LIMIT 1;").fetchone()
            current_ver = int(active["version"]) if active is not None else 0
            if current_ver != expected_version:
                raise OptimisticVersionConflictError(
                    f"rollback conflict: expected {expected_version}, active {current_ver}"
                )
            if cur.execute("SELECT 1 FROM galv_policies WHERE version = ?;", (target_version,)).fetchone() is None:
                raise PolicyNotFoundError(f"target policy version {target_version} not found")
            cur.execute("UPDATE galv_policies SET is_active = 0 WHERE is_active = 1;")
            cur.execute("UPDATE galv_policies SET is_active = 1 WHERE version = ?;", (target_version,))
            self._append_audit(
                cur, "POLICY_ROLLBACK", f"rollback-v{target_version}", target_version,
                {"from_version": current_ver, "to_version": target_version, "reason": reason}, now_ms,
            )
            row = cur.execute("SELECT * FROM galv_policies WHERE version = ?;", (target_version,)).fetchone()
            return self._row_to_policy(row)

    def commit_batch_shard(self, commit: CoilShardCommit, expected_version: int) -> CommitOutcome:
        """Idempotently persist a batch shard under BEGIN IMMEDIATE optimistic lock."""
        now_ms = commit.committed_ts_ms or int(time.time() * 1000)
        with self._immediate_tx() as cur:
            existing = cur.execute("SELECT * FROM coil_shards WHERE batch_id = ?;", (commit.batch_id,)).fetchone()
            if existing is not None:
                stored = self._row_to_shard(existing)
                if stored.digest != commit.digest or stored.policy_version != commit.policy_version:
                    raise ValueError(f"batch_id '{commit.batch_id}' committed with different digest or version")
                self._append_audit(cur, "IDEMPOTENT_REPLAY", commit.batch_id, stored.policy_version, {"digest": stored.digest}, now_ms)
                return CommitOutcome(False, True, stored.policy_version, stored.batch_id, stored)

            active = cur.execute("SELECT version FROM galv_policies WHERE is_active = 1 LIMIT 1;").fetchone()
            current_ver = int(active["version"]) if active is not None else 0
            if current_ver != expected_version or commit.policy_version != current_ver:
                raise OptimisticVersionConflictError(
                    f"batch commit conflict: expected={expected_version}, commit={commit.policy_version}, active={current_ver}"
                )
            cur.execute(
                "INSERT INTO coil_shards VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?);",
                (
                    commit.batch_id, commit.shard_id, commit.policy_version, commit.watermark_ms,
                    commit.active_count, commit.quarantined_count, commit.digest, commit.payload_json, now_ms,
                ),
            )
            self._append_audit(
                cur, "BATCH_COMMIT", commit.batch_id, commit.policy_version,
                {"shard_id": commit.shard_id, "active_count": commit.active_count, "quarantined_count": commit.quarantined_count, "digest": commit.digest},
                now_ms,
            )
            saved = cur.execute("SELECT * FROM coil_shards WHERE batch_id = ?;", (commit.batch_id,)).fetchone()
            return CommitOutcome(True, False, current_ver, commit.batch_id, self._row_to_shard(saved))

    def retract_shard(
        self,
        batch_id: str,
        reason: str = "late-coil-correction",
        ts_ms: int | None = None,
        basis: dict[str, object] | None = None,
    ) -> CoilShardCommit:
        """Mark a previously committed shard batch as retracted in WAL storage.

        Retraction is idempotent: repeating the same retract returns the stored row with
        ``already_retracted=True`` and only writes an ``IDEMPOTENT_REPLAY`` audit entry,
        so a retried withdrawal never removes the contribution twice or duplicates the
        correction audit trail.
        """
        now_ms = int(time.time() * 1000) if ts_ms is None else ts_ms
        with self._immediate_tx() as cur:
            row = cur.execute("SELECT * FROM coil_shards WHERE batch_id = ?;", (batch_id,)).fetchone()
            if row is None:
                raise KeyError(f"shard batch '{batch_id}' not found")
            was_retracted = bool(int(row["retracted"]))
            detail: dict[str, object] = {"reason": reason, "shard_id": str(row["shard_id"])}
            if basis:
                detail["decision_basis"] = basis
            if was_retracted:
                self._append_audit(
                    cur, "IDEMPOTENT_REPLAY", batch_id, int(row["policy_version"]),
                    {"action": "shard-retract", "reason": reason}, now_ms,
                )
                saved = self._row_to_shard(
                    cur.execute("SELECT * FROM coil_shards WHERE batch_id = ?;", (batch_id,)).fetchone()
                )
                return replace(saved, already_retracted=True)

            cur.execute("UPDATE coil_shards SET retracted = 1 WHERE batch_id = ?;", (batch_id,))
            self._append_audit(
                cur, "SHARD_RETRACT", batch_id, int(row["policy_version"]), detail, now_ms,
            )
            saved = self._row_to_shard(
                cur.execute("SELECT * FROM coil_shards WHERE batch_id = ?;", (batch_id,)).fetchone()
            )
            return replace(saved, already_retracted=False)

    def append_audit_event(
        self,
        event_type: str,
        batch_id: str,
        policy_version: int,
        detail: dict[str, object],
        ts_ms: int | None = None,
    ) -> AuditRow:
        """Append a standalone audit event (e.g. adjustment decision/reconciliation)."""
        now_ms = int(time.time() * 1000) if ts_ms is None else ts_ms
        with self._immediate_tx() as cur:
            self._append_audit(cur, event_type, batch_id, policy_version, detail, now_ms)
            row = cur.execute("SELECT * FROM coating_audit_rows ORDER BY row_id DESC LIMIT 1;").fetchone()
            return AuditRow(
                int(row["row_id"]), str(row["event_type"]), str(row["batch_id"]),
                int(row["policy_version"]), str(row["detail_json"]), int(row["created_ts_ms"]),
            )

    def upsert_report_group(
        self,
        *,
        group_key: str,
        group_id: str,
        policy_version: int,
        expected_batch_count: int,
        is_final: bool,
        status: str,
        last_decision: str,
        basis: dict[str, object],
        ts_ms: int | None = None,
    ) -> ReportGroupRecord:
        """Insert or update the durable split-batch cohort tracking record."""
        now_ms = int(time.time() * 1000) if ts_ms is None else ts_ms
        basis_json = json.dumps(basis, ensure_ascii=False, sort_keys=True)
        with self._immediate_tx() as cur:
            existing = cur.execute(
                "SELECT created_ts_ms FROM report_groups WHERE group_key = ?;", (group_key,)
            ).fetchone()
            created_ts = int(existing["created_ts_ms"]) if existing is not None else now_ms
            cur.execute(
                "INSERT INTO report_groups (group_key, group_id, policy_version, expected_batch_count, "
                "is_final, status, last_decision, basis_json, created_ts_ms, updated_ts_ms) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(group_key) DO UPDATE SET group_id=excluded.group_id, "
                "policy_version=excluded.policy_version, "
                "expected_batch_count=excluded.expected_batch_count, is_final=excluded.is_final, "
                "status=excluded.status, last_decision=excluded.last_decision, "
                "basis_json=excluded.basis_json, updated_ts_ms=excluded.updated_ts_ms;",
                (
                    group_key, group_id, int(policy_version), max(0, int(expected_batch_count)),
                    1 if is_final else 0, status, last_decision, basis_json, created_ts, now_ms,
                ),
            )
            row = cur.execute("SELECT * FROM report_groups WHERE group_key = ?;", (group_key,)).fetchone()
            return self._row_to_group(row)

    @staticmethod
    def _row_to_group(row: sqlite3.Row) -> ReportGroupRecord:
        return ReportGroupRecord(
            group_key=str(row["group_key"]),
            group_id=str(row["group_id"]),
            policy_version=int(row["policy_version"]),
            expected_batch_count=int(row["expected_batch_count"]),
            is_final=bool(int(row["is_final"])),
            status=str(row["status"]),
            last_decision=str(row["last_decision"]),
            basis_json=str(row["basis_json"]),
            created_ts_ms=int(row["created_ts_ms"]),
            updated_ts_ms=int(row["updated_ts_ms"]),
        )

    def get_report_group(self, group_key: str) -> ReportGroupRecord | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM report_groups WHERE group_key = ?;", (group_key,)
            ).fetchone()
            return self._row_to_group(row) if row is not None else None

    def list_report_groups(self, policy_version: int | None = None) -> list[ReportGroupRecord]:
        with self._lock:
            if policy_version is None:
                rows = self._conn.execute(
                    "SELECT * FROM report_groups ORDER BY updated_ts_ms DESC, group_key ASC;"
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM report_groups WHERE policy_version = ? "
                    "ORDER BY updated_ts_ms DESC, group_key ASC;",
                    (int(policy_version),),
                ).fetchall()
            return [self._row_to_group(r) for r in rows]

    def save_adjustment_receipt(
        self,
        *,
        receipt_id: str,
        batch_id: str,
        group_key: str,
        policy_version: int,
        decision: dict[str, object],
        ts_ms: int | None = None,
    ) -> AdjustmentReceiptRecord:
        """Persist the adjustment decision basis attached to a report/retract receipt."""
        now_ms = int(time.time() * 1000) if ts_ms is None else ts_ms
        decision_json = json.dumps(decision, ensure_ascii=False, sort_keys=True)
        with self._immediate_tx() as cur:
            cur.execute(
                "INSERT INTO adjustment_receipts (receipt_id, batch_id, group_key, policy_version, "
                "decision_json, created_ts_ms) VALUES (?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(receipt_id) DO UPDATE SET decision_json=excluded.decision_json, "
                "created_ts_ms=excluded.created_ts_ms;",
                (receipt_id, batch_id, group_key, int(policy_version), decision_json, now_ms),
            )
            row = cur.execute(
                "SELECT * FROM adjustment_receipts WHERE receipt_id = ?;", (receipt_id,)
            ).fetchone()
            return self._row_to_receipt(row)

    @staticmethod
    def _row_to_receipt(row: sqlite3.Row) -> AdjustmentReceiptRecord:
        return AdjustmentReceiptRecord(
            receipt_id=str(row["receipt_id"]),
            batch_id=str(row["batch_id"]),
            group_key=str(row["group_key"]),
            policy_version=int(row["policy_version"]),
            decision_json=str(row["decision_json"]),
            created_ts_ms=int(row["created_ts_ms"]),
        )

    def get_adjustment_receipt(self, receipt_id: str) -> AdjustmentReceiptRecord | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM adjustment_receipts WHERE receipt_id = ?;", (receipt_id,)
            ).fetchone()
            return self._row_to_receipt(row) if row is not None else None

    def list_adjustment_receipts(
        self, group_key: str | None = None, limit: int = 50
    ) -> list[AdjustmentReceiptRecord]:
        with self._lock:
            lim = max(1, min(500, int(limit)))
            if group_key is None:
                rows = self._conn.execute(
                    "SELECT * FROM adjustment_receipts ORDER BY rowid DESC LIMIT ?;", (lim,)
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM adjustment_receipts WHERE group_key = ? "
                    "ORDER BY rowid DESC LIMIT ?;",
                    (group_key, lim),
                ).fetchall()
            return [self._row_to_receipt(r) for r in rows]

    def record_adjustment_outcome(
        self,
        *,
        receipt_id: str,
        batch_id: str,
        group_key: str,
        policy_version: int,
        decision: dict[str, object],
        audit_event: str,
        audit_detail: dict[str, object],
        group_meta: dict[str, object] | None = None,
        ts_ms: int | None = None,
    ) -> AdjustmentReceiptRecord:
        """Atomically persist group tracking, decision receipt, and WAL audit event."""
        now_ms = int(time.time() * 1000) if ts_ms is None else ts_ms
        decision_json = json.dumps(decision, ensure_ascii=False, sort_keys=True)
        with self._immediate_tx() as cur:
            cur.execute(
                "INSERT INTO adjustment_receipts (receipt_id, batch_id, group_key, policy_version, "
                "decision_json, created_ts_ms) VALUES (?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(receipt_id) DO UPDATE SET decision_json=excluded.decision_json, "
                "created_ts_ms=excluded.created_ts_ms;",
                (receipt_id, batch_id, group_key, int(policy_version), decision_json, now_ms),
            )
            if group_meta is not None:
                basis_json = json.dumps(
                    group_meta.get("basis", {}), ensure_ascii=False, sort_keys=True
                )
                existing = cur.execute(
                    "SELECT created_ts_ms FROM report_groups WHERE group_key = ?;", (group_key,)
                ).fetchone()
                created_ts = int(existing["created_ts_ms"]) if existing is not None else now_ms
                cur.execute(
                    "INSERT INTO report_groups (group_key, group_id, policy_version, "
                    "expected_batch_count, is_final, status, last_decision, basis_json, "
                    "created_ts_ms, updated_ts_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                    "ON CONFLICT(group_key) DO UPDATE SET group_id=excluded.group_id, "
                    "policy_version=excluded.policy_version, "
                    "expected_batch_count=excluded.expected_batch_count, is_final=excluded.is_final, "
                    "status=excluded.status, last_decision=excluded.last_decision, "
                    "basis_json=excluded.basis_json, updated_ts_ms=excluded.updated_ts_ms;",
                    (
                        group_key, str(group_meta.get("group_id", group_key)), int(policy_version),
                        max(0, int(group_meta.get("expected_batch_count", 0) or 0)),
                        1 if group_meta.get("is_final") else 0,
                        str(group_meta.get("status", "open")),
                        str(group_meta.get("last_decision", decision.get("decision", ""))),
                        basis_json, created_ts, now_ms,
                    ),
                )
            self._append_audit(cur, audit_event, batch_id, int(policy_version), audit_detail, now_ms)
            row = cur.execute(
                "SELECT * FROM adjustment_receipts WHERE receipt_id = ?;", (receipt_id,)
            ).fetchone()
            return self._row_to_receipt(row)

    def list_active_shards(self, policy_version: int | None = None) -> list[CoilShardCommit]:
        with self._lock:
            if policy_version is None:
                rows = self._conn.execute(
                    "SELECT * FROM coil_shards WHERE retracted = 0 ORDER BY committed_ts_ms ASC, batch_id ASC;"
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM coil_shards WHERE retracted = 0 AND policy_version = ? "
                    "ORDER BY committed_ts_ms ASC, batch_id ASC;",
                    (policy_version,),
                ).fetchall()
            return [self._row_to_shard(r) for r in rows]

    def list_audit_rows(
        self,
        limit: int = 50,
        event_type: str | None = None,
        policy_version: int | None = None,
    ) -> list[AuditRow]:
        with self._lock:
            clauses: list[str] = []
            params: list[object] = []
            if event_type:
                clauses.append("event_type = ?")
                params.append(str(event_type))
            if policy_version is not None:
                clauses.append("policy_version = ?")
                params.append(int(policy_version))
            where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
            rows = self._conn.execute(
                f"SELECT * FROM coating_audit_rows {where} ORDER BY row_id DESC LIMIT ?;",
                (*params, max(1, limit)),
            ).fetchall()
            return [
                AuditRow(
                    int(r["row_id"]), str(r["event_type"]), str(r["batch_id"]),
                    int(r["policy_version"]), str(r["detail_json"]), int(r["created_ts_ms"]),
                )
                for r in rows
            ]

    def close(self) -> None:
        with self._lock:
            self._conn.close()
