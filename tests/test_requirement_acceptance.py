"""End-to-end acceptance tests for the split-batch air-knife offset contract.

Covers every clause of the line requirement:

1. concurrent / out-of-order split reports converge to the whole-batch offset;
2. restart and policy rollback do not lose the correction state;
3. retraction rebuilds the offset as if only valid batches were reported;
4. commit and retract retries never double-apply;
5. discarded policy versions (废版) stay out of the effective audit view;
6. the system-side timing decision is emitted with a full basis in every receipt;
7. same-scale throughput/memory stay within the current-line bounds.
"""

from __future__ import annotations

import io
import json
import os
import tempfile
import threading
import time
import unittest

from galv_knife_reduce import GalvHTTPApplication, GalvanizingCoordinator
from galv_knife_reduce.airknife_shard_agg import AirKnifeShardAggregator
from galv_knife_reduce.cli import run_cli
from galv_knife_reduce.coating_param_step import CoatingParamStepper
from galv_knife_reduce.galv_policy_store import GalvPolicyVersion
from galv_knife_reduce.strip_coil_intake import IntakeConfig, StripCoilIntakeService
from galv_knife_reduce.zinc_gauge_align import GaugeAlignConfig, ZincGaugeAligner


POLICY_V1 = GalvPolicyVersion(
    version=1,
    policy_name="gi-z120-standard",
    target_gsm=120.0,
    baseline_offset_gsm=120.0,
    pressure_nominal_kpa=34.0,
    gap_nominal_mm=1.15,
    dross_z_threshold=2.75,
    step_lr=0.08,
    grad_clip=0.45,
    decay_factor=0.92,
    created_ts_ms=1_700_000_000_000,
)

POLICY_V2 = GalvPolicyVersion(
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
    created_ts_ms=1_700_000_002_000,
)

PARITY_TOL = 1e-10


class SplitBatchFixture(unittest.TestCase):
    def setUp(self) -> None:
        self.intake = StripCoilIntakeService()
        self.agg = AirKnifeShardAggregator()
        self.aligner = ZincGaugeAligner()
        self.frames = self.intake.generate_synthetic_coil_frames(
            num_coils=1, zones_per_coil=4, frames_per_zone=4, include_anomalies=False
        )
        self.watermark_ms = max(f.ts_ms for f in self.frames) + 100
        self.canonical = self.intake.ingest_frames(
            self.frames, IntakeConfig(watermark_ms=self.watermark_ms)
        ).canonical_frames
        # Four split batches, each carrying one sample per zone (interleaved canonical slices).
        self.slices = [list(self.canonical[i::4]) for i in range(4)]

    def whole_offset(self, frames=None, policy: GalvPolicyVersion = POLICY_V1):
        """Reference offset produced by one full-batch align+reduce+single param commit."""
        frames = self.canonical if frames is None else frames
        ingested = self.intake.ingest_frames(frames, IntakeConfig(watermark_ms=self.watermark_ms))
        cfg = GaugeAlignConfig(
            policy_version=policy.version,
            target_gsm=policy.target_gsm,
            baseline_offset_gsm=policy.baseline_offset_gsm,
            pressure_nominal_kpa=policy.pressure_nominal_kpa,
            gap_nominal_mm=policy.gap_nominal_mm,
        )
        aligned = self.aligner.align_frames(ingested.canonical_frames, cfg)
        whole = self.agg.reduce_aligned_points(
            aligned.points, "reference-whole", policy.version, policy.pressure_nominal_kpa
        )
        stepper = CoatingParamStepper(policy_version=policy.version)
        stepper.accumulate_shard(whole, policy)
        return stepper.commit_step(policy)

    def assert_offsets_match_reference(self, coord: GalvanizingCoordinator, reference) -> float:
        state = coord.get_policy_status()["param_state"]["zone_offsets"]
        max_delta = 0.0
        for z_idx, expected in reference.zone_offsets.items():
            got = state.get(str(z_idx)) or state.get(z_idx)
            self.assertIsNotNone(got, f"missing zone {z_idx} offsets")
            max_delta = max(
                max_delta,
                abs(got["pressure_offset_kpa"] - expected.pressure_offset_kpa),
                abs(got["gap_offset_mm"] - expected.gap_offset_mm),
            )
        self.assertLessEqual(max_delta, PARITY_TOL, f"offset parity delta {max_delta}")
        return max_delta


class TestSplitBatchOffsetParity(SplitBatchFixture):
    def test_scrambled_sequential_split_matches_whole_batch(self) -> None:
        coord = GalvanizingCoordinator(":memory:")
        self.addCleanup(coord.close)
        for idx in (3, 0, 2, 1):  # arrival order differs from canonical slice order
            receipt = coord.submit_coil_batch(
                batch_id=f"seq-{idx}",
                frames=self.slices[idx],
                watermark_ms=self.watermark_ms,
                shard_id=f"seq-shard-{idx}",
                group_id="coil-0001",
                expected_batch_count=4,
            )
            self.assertEqual(receipt["policy_version"], 1)
        final = coord.get_adjustment_report(group_id="coil-0001")["current_adjustment"]
        self.assertEqual(final["decision"], "settle")
        delta = self.assert_offsets_match_reference(coord, self.whole_offset())
        self.assertEqual(delta, 0.0)

    def test_concurrent_threads_out_of_order_converge_to_whole(self) -> None:
        coord = GalvanizingCoordinator(":memory:")
        self.addCleanup(coord.close)
        errors: list[BaseException] = []

        def worker(idx: int) -> None:
            try:
                coord.submit_coil_batch(
                    batch_id=f"conc-{idx}",
                    frames=self.slices[idx],
                    watermark_ms=self.watermark_ms,
                    shard_id=f"conc-shard-{idx}",
                    group_id="coil-concurrent",
                    expected_batch_count=4,
                )
            except BaseException as exc:  # pragma: no cover - asserted below
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(idx,)) for idx in (3, 1, 2, 0)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        self.assertEqual(errors, [])
        self.assertFalse(any(t.is_alive() for t in threads))
        final = coord.get_adjustment_report(group_id="coil-concurrent")["current_adjustment"]
        self.assertEqual(final["decision"], "settle")
        self.assertEqual(
            coord.get_policy_status()["merged_state"]["total_active_count"],
            len(self.canonical),
        )
        self.assert_offsets_match_reference(coord, self.whole_offset())

    def test_auto_grouping_by_single_coil_id_without_group_field(self) -> None:
        coord = GalvanizingCoordinator(":memory:")
        self.addCleanup(coord.close)
        for idx in range(4):
            # No group_id / expected count: every slice belongs to the same sole coil id.
            receipt = coord.submit_coil_batch(
                batch_id=f"auto-{idx}",
                frames=self.slices[idx],
                watermark_ms=self.watermark_ms,
                shard_id=f"auto-shard-{idx}",
            )
            self.assertEqual(receipt["group_id"], "coil:CGL-26-0001")
        self.assert_offsets_match_reference(coord, self.whole_offset())

    def test_concurrent_http_dispatch_receipts_converge(self) -> None:
        coord = GalvanizingCoordinator(":memory:")
        self.addCleanup(coord.close)
        app = GalvHTTPApplication(coord)
        bodies = [
            json.dumps(
                {
                    "batch_id": f"http-conc-{idx}",
                    "watermark_ms": self.watermark_ms,
                    "group_id": "http-coil",
                    "expected_batch_count": 4,
                    "frames": [f.to_dict() for f in self.slices[idx]],
                }
            ).encode("utf-8")
            for idx in range(4)
        ]
        responses: list[tuple[int, dict]] = []
        barrier = threading.Barrier(4)

        def dispatch(body: bytes) -> None:
            barrier.wait(timeout=5)
            responses.append(app.dispatch("POST", "/api/v1/galvanizing/coils", body))

        threads = [threading.Thread(target=dispatch, args=(b,)) for b in bodies]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        self.assertEqual(len(responses), 4)
        self.assertTrue(all(status == 200 for status, _ in responses))
        status, policy = app.dispatch("GET", "/api/v1/galvanizing/policy")
        self.assertEqual(status, 200)
        self.assertEqual(policy["current_adjustment"]["decision"], "settle")
        reference = self.whole_offset()
        state = policy["param_state"]["zone_offsets"]
        max_delta = max(
            abs(state[str(z)]["pressure_offset_kpa"] - off.pressure_offset_kpa)
            for z, off in reference.zone_offsets.items()
        )
        self.assertLessEqual(max_delta, PARITY_TOL)


class TestRetractionValidOnly(SplitBatchFixture):
    def _submit_four(self, coord: GalvanizingCoordinator, prefix: str, group: str) -> None:
        for idx in range(4):
            coord.submit_coil_batch(
                batch_id=f"{prefix}-{idx}",
                frames=self.slices[idx],
                watermark_ms=self.watermark_ms,
                shard_id=f"{prefix}-shard-{idx}",
                group_id=group,
                expected_batch_count=4,
            )

    def test_inprocess_retract_matches_valid_only_reduction(self) -> None:
        coord = GalvanizingCoordinator(":memory:")
        self.addCleanup(coord.close)
        self._submit_four(coord, "inproc", "g")
        retract = coord.retract_batch("inproc-2", reason="bad-edge-batch")
        self.assertEqual(retract["retracted"], True)
        self.assertEqual(retract["adjustment"]["decision"], "reconcile")
        valid_frames = [f for idx in (0, 1, 3) for f in self.slices[idx]]
        reference = self.whole_offset(valid_frames)
        self.assertEqual(retract["remaining_active_count"], 12)
        self.assert_offsets_match_reference(coord, reference)

    def test_restart_then_retract_corrects_offset(self) -> None:
        with tempfile.TemporaryDirectory(prefix="galv-accept-") as tmpdir:
            db_path = os.path.join(tmpdir, "accept.db")
            coord = GalvanizingCoordinator(db_path=db_path)
            self._submit_four(coord, "rest", "rest-g")
            coord.close()

            restarted = GalvanizingCoordinator(db_path=db_path)
            try:
                status = restarted.get_policy_status()
                self.assertEqual(status["merged_state"]["total_active_count"], len(self.canonical))
                retract = restarted.retract_batch("rest-2", reason="after-restart-reinspection")
                self.assertEqual(retract["remaining_active_count"], 12)
                self.assertEqual(retract["adjustment"]["decision"], "reconcile")
                valid_frames = [f for idx in (0, 1, 3) for f in self.slices[idx]]
                self.assert_offsets_match_reference(restarted, self.whole_offset(valid_frames))
            finally:
                restarted.close()

    def test_retract_retry_is_idempotent_with_single_retraction_audit(self) -> None:
        coord = GalvanizingCoordinator(":memory:")
        self.addCleanup(coord.close)
        self._submit_four(coord, "idem", "idem-g")
        first = coord.retract_batch("idem-1", reason="rework")
        second = coord.retract_batch("idem-1", reason="rework-retry")
        self.assertFalse(first["idempotent_replay"])
        self.assertTrue(second["idempotent_replay"])
        self.assertEqual(
            second["adjustment"]["adjustment_id"], first["adjustment"]["adjustment_id"]
        )
        rows = coord.store.list_audit_rows(limit=500)
        retract_events = [
            r for r in rows if r.event_type == "SHARD_RETRACT" and r.batch_id == "idem-1"
        ]
        self.assertEqual(len(retract_events), 1)
        replay_events = [
            r for r in rows if r.event_type == "IDEMPOTENT_REPLAY" and r.batch_id == "idem-1"
        ]
        self.assertGreaterEqual(len(replay_events), 1)
        # The corrected offset is stable across the retry.
        valid_frames = [f for idx in (0, 2, 3) for f in self.slices[idx]]
        self.assert_offsets_match_reference(coord, self.whole_offset(valid_frames))


class TestRollbackAndDiscardedAudit(SplitBatchFixture):
    def test_rollback_isolates_discarded_version_and_retract_corrects(self) -> None:
        coord = GalvanizingCoordinator(":memory:")
        self.addCleanup(coord.close)
        for idx in range(4):
            coord.submit_coil_batch(
                batch_id=f"rb-{idx}",
                frames=self.slices[idx],
                watermark_ms=self.watermark_ms,
                shard_id=f"rb-shard-{idx}",
                group_id="rb-coil",
                expected_batch_count=4,
            )
        coord.publish_policy(POLICY_V2, expected_version=1)
        coord.submit_coil_batch(
            batch_id="rb-v2-only",
            frames=self.slices[0],
            watermark_ms=self.watermark_ms,
            shard_id="rb-v2-shard",
            group_id="rb-v2-coil",
            expected_batch_count=1,
            expected_version=2,
        )
        rolled = coord.rollback_policy(target_version=1, expected_version=2, reason="canary-abort")
        self.assertEqual(rolled["active_policy"]["version"], 1)

        report = coord.get_audit_report(limit=200)
        self.assertEqual(report["discarded_policy_versions"], [2])
        self.assertTrue(all(s["policy_version"] == 1 for s in report["active_shards"]))
        self.assertEqual({s["batch_id"] for s in report["active_shards"]},
                         {"rb-0", "rb-1", "rb-2", "rb-3"})
        # The discarded v2 shard remains visible only in the separated cross-version list / log.
        self.assertIn("rb-v2-only", {s["batch_id"] for s in report["cross_version_live_shards"]})
        self.assertTrue(any(r["batch_id"] == "rb-v2-only" for r in report["audit_rows"]))

        retract = coord.retract_batch("rb-1", reason="rollback-line-rework")
        self.assertEqual(retract["active_policy_version"], 1)
        self.assertEqual(retract["adjustment"]["decision"], "reconcile")
        valid_frames = [f for idx in (0, 2, 3) for f in self.slices[idx]]
        self.assert_offsets_match_reference(coord, self.whole_offset(valid_frames))

    def test_effective_audit_scope_excludes_discarded_policy_events(self) -> None:
        coord = GalvanizingCoordinator(":memory:")
        self.addCleanup(coord.close)
        coord.submit_coil_batch(
            batch_id="audit-v1", frames=self.slices[0], watermark_ms=self.watermark_ms,
            group_id="audit-g", expected_batch_count=1,
        )
        coord.publish_policy(POLICY_V2, expected_version=1)
        coord.submit_coil_batch(
            batch_id="audit-v2", frames=self.slices[1], watermark_ms=self.watermark_ms,
            group_id="audit-v2-g", expected_batch_count=1, expected_version=2,
        )
        coord.rollback_policy(target_version=1, expected_version=2)
        app = GalvHTTPApplication(coord)
        status, payload = app.dispatch("GET", "/api/v1/galvanizing/audit?scope=effective&limit=200")
        self.assertEqual(status, 200)
        self.assertTrue(payload["audit_rows"])
        self.assertTrue(all(row["policy_version"] == 1 for row in payload["audit_rows"]))
        status_all, full = app.dispatch("GET", "/api/v1/galvanizing/audit?limit=200")
        self.assertEqual(status_all, 200)
        self.assertTrue(any(row["policy_version"] == 2 for row in full["audit_rows"]))


class TestRetryIdempotency(SplitBatchFixture):
    def test_duplicate_submit_returns_same_receipt_without_duplicate_commit(self) -> None:
        coord = GalvanizingCoordinator(":memory:")
        self.addCleanup(coord.close)
        kwargs = dict(
            batch_id="dup-batch",
            frames=self.slices[0],
            watermark_ms=self.watermark_ms,
            shard_id="dup-shard",
            group_id="dup-g",
            expected_batch_count=1,
        )
        first = coord.submit_coil_batch(**kwargs)
        second = coord.submit_coil_batch(**kwargs)
        self.assertTrue(first["applied"])
        self.assertFalse(second["applied"])
        self.assertTrue(second["idempotent_replay"])
        self.assertEqual(
            first["adjustment"]["adjustment_id"], second["adjustment"]["adjustment_id"]
        )
        commits = [
            r for r in coord.store.list_audit_rows(limit=500)
            if r.event_type == "BATCH_COMMIT" and r.batch_id == "dup-batch"
        ]
        self.assertEqual(len(commits), 1)

    def test_concurrent_identical_submit_applies_once(self) -> None:
        coord = GalvanizingCoordinator(":memory:")
        self.addCleanup(coord.close)
        outcomes: list[dict] = []
        barrier = threading.Barrier(8)

        def worker() -> None:
            barrier.wait(timeout=5)
            outcomes.append(
                coord.submit_coil_batch(
                    batch_id="same-batch",
                    frames=self.slices[0],
                    watermark_ms=self.watermark_ms,
                    shard_id="same-shard",
                    group_id="same-g",
                    expected_batch_count=1,
                )
            )

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        self.assertEqual(len(outcomes), 8)
        applied = [r for r in outcomes if r["applied"]]
        replays = [r for r in outcomes if r["idempotent_replay"]]
        self.assertEqual(len(applied), 1)
        self.assertEqual(len(replays), 7)
        commits = [
            r for r in coord.store.list_audit_rows(limit=500)
            if r.event_type == "BATCH_COMMIT" and r.batch_id == "same-batch"
        ]
        self.assertEqual(len(commits), 1)


class TestTimingReceiptBasis(SplitBatchFixture):
    def test_every_receipt_carries_decision_and_evidence(self) -> None:
        coord = GalvanizingCoordinator(":memory:")
        self.addCleanup(coord.close)
        decisions: list[str] = []
        for idx in range(4):
            receipt = coord.submit_coil_batch(
                batch_id=f"basis-{idx}",
                frames=self.slices[idx],
                watermark_ms=self.watermark_ms,
                shard_id=f"basis-shard-{idx}",
                group_id="basis-g",
                expected_batch_count=4,
            )
            adjustment = receipt["adjustment"]
            for key in (
                "decision",
                "applied",
                "adjustment_id",
                "reason_codes",
                "received_batches",
                "expected_batches",
                "coverage_ratio",
                "decision_basis",
                "zone_offsets",
                "canonical_zone_offsets",
            ):
                self.assertIn(key, adjustment)
            self.assertTrue(adjustment["reason_codes"])
            self.assertIn("timing_policy", adjustment["decision_basis"])
            decisions.append(adjustment["decision"])
        self.assertEqual(decisions[-1], "settle")
        self.assert_offsets_match_reference(coord, self.whole_offset())

        report = coord.get_adjustment_report(group_id="basis-g")
        self.assertEqual(len(report["receipts"]), 4)
        # The receipts are JSON-serializable and persisted across the store.
        json.dumps(report, ensure_ascii=False)

    def test_manual_settle_endpoint_forces_canonical(self) -> None:
        app_coord = GalvanizingCoordinator(":memory:")
        self.addCleanup(app_coord.close)
        app = GalvHTTPApplication(app_coord)
        for idx in range(3):
            body = json.dumps(
                {
                    "batch_id": f"settle-{idx}",
                    "watermark_ms": self.watermark_ms,
                    "group_id": "settle-g",
                    "expected_batch_count": 4,
                    "frames": [f.to_dict() for f in self.slices[idx]],
                }
            ).encode()
            status, _ = app.dispatch("POST", "/api/v1/galvanizing/coils", body)
            self.assertEqual(status, 200)
        status, payload = app.dispatch(
            "POST",
            "/api/v1/galvanizing/adjust/settle",
            json.dumps({"group_id": "settle-g", "reason": "quorum-manual"}).encode(),
        )
        self.assertEqual(status, 200)
        self.assertTrue(payload["settled"])
        self.assertEqual(payload["adjustment"]["decision"], "settle")
        reference = self.whole_offset([f for idx in (0, 1, 2) for f in self.slices[idx]])
        state = app_coord.get_policy_status()["param_state"]["zone_offsets"]
        delta = max(
            abs(state[str(z)]["pressure_offset_kpa"] - off.pressure_offset_kpa)
            for z, off in reference.zone_offsets.items()
        )
        self.assertLessEqual(delta, PARITY_TOL)


class TestScaleAndCli(unittest.TestCase):
    def test_480_items_10_batches_coordinator_parity_and_speed(self) -> None:
        intake = StripCoilIntakeService()
        frames = intake.generate_synthetic_coil_frames(
            num_coils=20, zones_per_coil=6, frames_per_zone=4, include_anomalies=False
        )
        wm = max(f.ts_ms for f in frames) + 100
        expected_active = intake.ingest_frames(frames, IntakeConfig(watermark_ms=wm)).active_count
        buckets = intake.partition_by_shard(frames, num_shards=10)
        coord = GalvanizingCoordinator(":memory:")
        try:
            started = time.perf_counter()
            for idx, bucket in enumerate(buckets):
                receipt = coord.submit_coil_batch(
                    batch_id=f"scale-{idx:02d}",
                    frames=bucket,
                    watermark_ms=wm,
                    shard_id=f"scale-shard-{idx}",
                    group_id="scale-cohort",
                    expected_batch_count=10,
                )
                self.assertEqual(receipt["active_count"] + receipt["masked_count"]
                                 + receipt["future_blocked_count"], len(bucket))
            elapsed = time.perf_counter() - started
            self.assertLess(elapsed, 10.0, f"coordinator scale run too slow: {elapsed:.2f}s")
            status = coord.get_policy_status()
            self.assertEqual(status["merged_state"]["total_active_count"], expected_active)
            self.assertEqual(
                coord.get_adjustment_report(group_id="scale-cohort")["current_adjustment"]["decision"],
                "settle",
            )
        finally:
            coord.close()

    def test_streaming_benchmark_keeps_linear_memory_and_throughput(self) -> None:
        from galv_knife_reduce.coating_parity_suite import CoatingParitySuite

        report = CoatingParitySuite().run_linear_memory_benchmark(num_items=480, batch_size=48)
        self.assertEqual(report.items_processed, 480)
        self.assertGreater(report.throughput_items_per_sec, 5_000.0)
        self.assertLess(report.memory_growth_ratio, 3.0)

    def test_cli_drill_passes_all_acceptance_checks(self) -> None:
        output = io.StringIO()
        exit_code = run_cli(["drill"], stdout_stream=output)
        self.assertEqual(exit_code, 0, output.getvalue()[:2000])
        payload = json.loads(output.getvalue())
        self.assertTrue(payload["passed"])
        self.assertEqual(payload["passed_count"], payload["check_count"])


if __name__ == "__main__":
    unittest.main()
