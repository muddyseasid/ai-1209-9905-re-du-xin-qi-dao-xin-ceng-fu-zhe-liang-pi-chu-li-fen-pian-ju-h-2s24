"""SQLite WAL policy, shard commit, retraction, and rollback store."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from contextlib import contextmanager
from typing import Iterator

from .dto import (
    AuditRow,
    CoilShardCommit,
    CommitOutcome,
    GalvPolicyVersion,
    OptimisticVersionConflictError,
    PolicyNotFoundError,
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

    def retract_shard(self, batch_id: str, reason: str = "late-coil-correction", ts_ms: int | None = None) -> CoilShardCommit:
        """Mark a previously committed shard batch as retracted in WAL storage."""
        now_ms = int(time.time() * 1000) if ts_ms is None else ts_ms
        with self._immediate_tx() as cur:
            row = cur.execute("SELECT * FROM coil_shards WHERE batch_id = ?;", (batch_id,)).fetchone()
            if row is None:
                raise KeyError(f"shard batch '{batch_id}' not found")
            cur.execute("UPDATE coil_shards SET retracted = 1 WHERE batch_id = ?;", (batch_id,))
            self._append_audit(
                cur, "SHARD_RETRACT", batch_id, int(row["policy_version"]),
                {"reason": reason, "shard_id": str(row["shard_id"])}, now_ms,
            )
            return self._row_to_shard(cur.execute("SELECT * FROM coil_shards WHERE batch_id = ?;", (batch_id,)).fetchone())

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

    def list_audit_rows(self, limit: int = 50) -> list[AuditRow]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM coating_audit_rows ORDER BY row_id DESC LIMIT ?;",
                (max(1, limit),),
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
