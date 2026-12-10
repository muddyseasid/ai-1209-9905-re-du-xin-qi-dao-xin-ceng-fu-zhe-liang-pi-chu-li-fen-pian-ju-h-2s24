"""Unit tests for galv_policy_store subpackage."""

from __future__ import annotations

import os
import tempfile
import unittest

from galv_knife_reduce.galv_policy_store import (
    CoilShardCommit,
    GalvPolicyStore,
    GalvPolicyVersion,
    OptimisticVersionConflictError,
    PolicyNotFoundError,
)


class TestGalvPolicyStore(unittest.TestCase):
    def setUp(self) -> None:
        self.store = GalvPolicyStore(":memory:")

    def tearDown(self) -> None:
        self.store.close()

    def _commit(self, batch_id: str, version: int = 1, digest: str = "abc123") -> CoilShardCommit:
        return CoilShardCommit(
            batch_id=batch_id,
            shard_id="shard-0",
            policy_version=version,
            watermark_ms=1_700_000_000_500,
            active_count=12,
            quarantined_count=1,
            digest=digest,
            payload_json='{"ok": true}',
            committed_ts_ms=1_700_000_000_600,
        )

    def _policy_v2(self) -> GalvPolicyVersion:
        return GalvPolicyVersion(
            version=2,
            policy_name="gi-z125-tight",
            target_gsm=125.0,
            baseline_offset_gsm=125.0,
            pressure_nominal_kpa=36.0,
            gap_nominal_mm=1.10,
            dross_z_threshold=2.2,
            step_lr=0.06,
            grad_clip=0.35,
            decay_factor=0.90,
            created_ts_ms=1_700_000_001_000,
        )

    def test_bootstrap_creates_active_policy_v1(self) -> None:
        active = self.store.get_active_policy()
        self.assertEqual(active.version, 1)
        self.assertTrue(active.is_active)
        self.assertEqual(len(self.store.list_policies()), 1)

    def test_idempotent_batch_commit_deduplicates_and_detects_digest_mismatch(self) -> None:
        first = self.store.commit_batch_shard(self._commit("b-001", 1, "dig-1"), expected_version=1)
        self.assertTrue(first.applied)
        self.assertFalse(first.idempotent_replay)

        replay = self.store.commit_batch_shard(self._commit("b-001", 1, "dig-1"), expected_version=1)
        self.assertFalse(replay.applied)
        self.assertTrue(replay.idempotent_replay)

        with self.assertRaises(ValueError):
            self.store.commit_batch_shard(self._commit("b-001", 1, "dig-DIFFERENT"), expected_version=1)

    def test_optimistic_lock_rejects_stale_policy_version_on_commit_and_publish(self) -> None:
        self.store.publish_policy(self._policy_v2(), expected_version=1)
        with self.assertRaises(OptimisticVersionConflictError):
            self.store.commit_batch_shard(self._commit("b-stale", 1, "dig-s"), expected_version=1)
        with self.assertRaises(OptimisticVersionConflictError):
            self.store.publish_policy(
                GalvPolicyVersion(
                    version=3,
                    policy_name="v3",
                    target_gsm=130.0,
                    baseline_offset_gsm=130.0,
                    pressure_nominal_kpa=37.0,
                    gap_nominal_mm=1.08,
                    dross_z_threshold=2.1,
                    step_lr=0.05,
                    grad_clip=0.30,
                    decay_factor=0.90,
                    created_ts_ms=1_700_000_002_000,
                ),
                expected_version=1,
            )

    def test_retract_shard_marks_retracted_and_writes_audit_row(self) -> None:
        self.store.commit_batch_shard(self._commit("b-ret", 1, "dig-r"), expected_version=1)
        self.assertEqual(len(self.store.list_active_shards()), 1)
        retracted = self.store.retract_shard("b-ret", reason="edge-reinspection")
        self.assertTrue(retracted.retracted)
        self.assertEqual(len(self.store.list_active_shards()), 0)
        events = [row.event_type for row in self.store.list_audit_rows(limit=10)]
        self.assertIn("SHARD_RETRACT", events)

    def test_rollback_policy_restores_previous_version_and_validates_target(self) -> None:
        self.store.publish_policy(self._policy_v2(), expected_version=1)
        self.assertEqual(self.store.get_active_policy().version, 2)

        rolled = self.store.rollback_policy(target_version=1, expected_version=2, reason="revert")
        self.assertEqual(rolled.version, 1)
        self.assertEqual(self.store.get_active_policy().version, 1)

        with self.assertRaises(PolicyNotFoundError):
            self.store.rollback_policy(target_version=99, expected_version=1)

    def test_wal_disk_persistence_roundtrip(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_file = os.path.join(tmpdir, "galv.db")
            disk_store = GalvPolicyStore(db_file)
            try:
                disk_store.commit_batch_shard(self._commit("disk-b1", 1, "dig-d1"), expected_version=1)
                disk_store.publish_policy(self._policy_v2(), expected_version=1)
            finally:
                disk_store.close()

            reopened = GalvPolicyStore(db_file)
            try:
                self.assertEqual(reopened.get_active_policy().version, 2)
                self.assertEqual(len(reopened.list_active_shards(policy_version=1)), 1)
            finally:
                reopened.close()

    def test_retract_unknown_batch_raises_key_error(self) -> None:
        with self.assertRaises(KeyError):
            self.store.retract_shard("non-existent-batch")


if __name__ == "__main__":
    unittest.main()
